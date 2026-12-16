package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.boletopay.payment.domain.boleto.BoletoParser;
import com.boletopay.balance.application.port.in.ReleaseReservationUseCase;
import com.boletopay.balance.application.port.out.ReservationRepository;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.TransitionRecord;
import com.boletopay.payment.domain.saga.Trigger;
import com.boletopay.settlement.domain.SettleResult;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.IntegrationTest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestClient;

class ReconciliationIT extends IntegrationTest {

    private static final long AMOUNT_77 = 15_077;
    private static final long AMOUNT_HAPPY = 15_000;

    @Autowired ReconcileSettlementsUseCase job;
    @Autowired SagaOrchestratorService orchestrator;
    @Autowired SagaRepository sagas;
    @Autowired ReservationRepository reservations;
    @Autowired ReleaseReservationUseCase balance;
    @Autowired BoletoParser parser;
    @Autowired JdbcTemplate jdbc;

    private final RestClient http = RestClient.builder().baseUrl("http://localhost:" + PORT).build();

    private UUID post(String code, String account) {
        JsonNode body = http.post().uri("/api/v1/payments").contentType(MediaType.APPLICATION_JSON)
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .body(Map.of("code", code, "payerAccountId", account))
                .retrieve().body(JsonNode.class);
        return UUID.fromString(body.get("workflowId").asText());
    }

    private JsonNode status(UUID id) {
        return http.get().uri("/api/v1/payments/status?workflowId={id}", id).retrieve().body(JsonNode.class);
    }

    private void awaitState(UUID id, SagaState state) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(
                () -> assertThat(saga(id).state()).isEqualTo(state));
    }

    /** Settlement gave up on the call, so the saga is due for reconciliation now instead of after staleAfter. */
    private void awaitParked(UUID id) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            Saga s = saga(id);
            assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
            assertThat(s.lastTrigger()).isEqualTo("SETTLEMENT_OUTCOME_UNKNOWN");
        });
    }

    private void awaitReservation(UUID id, String status) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(
                () -> assertThat(reservationStatus(id)).isEqualTo(status));
    }

    private Saga saga(UUID id) {
        return sagas.findById(id).orElseThrow();
    }

    private String key(UUID id) {
        return "stl-" + id;
    }

    private String reservationStatus(UUID id) {
        return jdbc.queryForObject("SELECT status FROM reservation WHERE saga_id = ?", String.class, id);
    }

    private String mockStatus(String key) {
        return jdbc.queryForObject("SELECT status FROM mock_settlement WHERE settlement_key = ?", String.class, key);
    }

    /** Leftover sagas from other tests can fill a batch, so run passes until this test's saga was queried. */
    private void runUntilQueried(UUID id) {
        await().atMost(Duration.ofSeconds(30)).until(() -> {
            job.runOnce();
            return faults.queryCallsByKey.containsKey(key(id));
        });
    }

    /** Runs passes until nothing is due, so a later assertion about "not claimed" cannot pass by starvation. */
    private void drainDue() {
        await().atMost(Duration.ofSeconds(30)).until(() -> job.runOnce() == 0);
    }

    private UUID parked77(String account) {
        UUID id = post(DemoBoletos.PARK_150_77, account);
        awaitParked(id);
        // Parking hangs settle calls past the timeout, which can trip the breaker and mask the mock from later calls.
        resilience.circuitBreaker().reset();
        return id;
    }

    /** Parks a happy-amount saga because settlement is unreachable, so the mock never sees the key. */
    private UUID parkedNeverSeen(String account) {
        faults.unreachable.set(true);
        UUID id = post(DemoBoletos.HAPPY_150_00, account);
        awaitParked(id);
        return id;
    }

    @Test
    void parked77ReconcilesToDoneAndCaptures() {
        String acc = newAccount(100_000);
        UUID id = parked77(acc);

        runUntilQueried(id);

        awaitState(id, SagaState.DONE);
        awaitReservation(id, "CAPTURED");
        assertThat(balanceOf(acc)).isEqualTo(100_000 - AMOUNT_77);
    }

    @Test
    void queryRejectedMovesToRejectedAndReleases() {
        String acc = newAccount(100_000);
        UUID id = parked77(acc);
        jdbc.update("UPDATE mock_settlement SET status = 'REJECTED' WHERE settlement_key = ?", key(id));

        runUntilQueried(id);

        awaitState(id, SagaState.REJECTED);
        awaitReservation(id, "RELEASED");
        assertThat(saga(id).reason()).isEqualTo("SETTLEMENT_REJECTED");
        assertThat(balanceOf(acc)).isEqualTo(100_000);
    }

    @Test
    void inFlightStaysParkedWithBackoff() {
        UUID id = parked77(newAccount(100_000));
        jdbc.update("UPDATE mock_settlement SET status = 'IN_FLIGHT' WHERE settlement_key = ?", key(id));

        runUntilQueried(id);

        Saga s = saga(id);
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
        assertThat(s.attempts()).isEqualTo(1);
        assertThat(s.nextAttemptAt()).isEqualTo(clock.instant().plusSeconds(10));
        assertThat(reservationStatus(id)).isEqualTo("HELD");
    }

    @Test
    void amount88NeverSeenResendsSameKeyAndReachesDone() {
        UUID id = post(DemoBoletos.RESEND_150_88, newAccount(100_000));
        awaitParked(id);
        resilience.circuitBreaker().reset();
        String keyBefore = saga(id).settlementKey();

        runUntilQueried(id);

        awaitState(id, SagaState.DONE);
        Saga s = saga(id);
        assertThat(s.resendCount()).isEqualTo(1);
        assertThat(s.settlementKey()).isEqualTo(keyBefore).isEqualTo(key(id));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM mock_settlement WHERE settlement_key = ?",
                Integer.class, key(id))).isEqualTo(1);
    }

    @Test
    void resendSkippedWhileSettlePaymentStillUnsent() {
        UUID id = parked77(newAccount(100_000));
        poller.pause();
        try {
            orchestrator.apply(id, Trigger.SETTLEMENT_NOT_SEEN);
            orchestrator.apply(id, Trigger.SETTLEMENT_TIMED_OUT);
            orchestrator.apply(id, Trigger.SETTLEMENT_NOT_SEEN);

            assertThat(jdbc.queryForObject("""
                    SELECT count(*) FROM outbox
                    WHERE saga_id = ? AND message_type = 'SettlePayment' AND status = 'PENDING'""",
                    Integer.class, id)).isEqualTo(1);
            assertThat(saga(id).state()).isEqualTo(SagaState.SETTLEMENT_SENT);
        } finally {
            poller.resume();
        }
    }

    @Test
    void pastDeadlineNeverSeenCancelsAndReleases() {
        String acc = newAccount(100_000);
        UUID id = parkedNeverSeen(acc);
        clock.advance(Duration.ofMinutes(31));
        faults.unreachable.set(false);

        runUntilQueried(id);

        awaitState(id, SagaState.REJECTED);
        awaitReservation(id, "RELEASED");
        assertThat(saga(id).reason()).isEqualTo("SETTLEMENT_ABANDONED");
        assertThat(mockStatus(key(id))).isEqualTo("CANCELLED");
        assertThat(balanceOf(acc)).isEqualTo(100_000);
    }

    @Test
    void delayedSettleAfterCancelIsRejectedAndSagaStaysRejected() {
        String acc = newAccount(100_000);
        UUID id = parkedNeverSeen(acc);
        clock.advance(Duration.ofMinutes(31));
        faults.unreachable.set(false);
        runUntilQueried(id);
        awaitReservation(id, "RELEASED");

        assertThat(faults.settle(key(id), AMOUNT_HAPPY)).isEqualTo(SettleResult.REJECTED);
        orchestrator.handle(new SagaMessage.SettlementRejected(id));

        assertThat(saga(id).state()).isEqualTo(SagaState.REJECTED);
        assertThat(saga(id).reason()).isEqualTo("SETTLEMENT_ABANDONED");
        assertThat(balanceOf(acc)).isEqualTo(100_000);
    }

    @Test
    void pastDeadlineUnreachableStaysParkedWithFundsHeld() {
        UUID id = parkedNeverSeen(newAccount(100_000));
        clock.advance(Duration.ofMinutes(31));

        runUntilQueried(id);

        Saga s = saga(id);
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
        assertThat(s.attempts()).isEqualTo(1);
        assertThat(reservationStatus(id)).isEqualTo("HELD");
    }

    @Test
    void unansweredSettlementIsReconciledAfterStaleAfter() {
        String acc = newAccount(100_000);
        UUID id = UUID.randomUUID();
        Instant now = clock.instant();
        // As BALANCE_RESERVED leaves it, but the SettlePayment was lost: no answer will ever arrive.
        sagas.insert(new Saga(id, SagaState.SETTLEMENT_SENT, null, "BALANCE_RESERVED",
                parser.parse(DemoBoletos.HAPPY_150_00).barcode(), AMOUNT_HAPPY, acc, key(id), 0, 0,
                now.plus(Duration.ofSeconds(30)), now.plus(Duration.ofMinutes(30)), now, now));
        reservations.insertHeld(id, acc, AMOUNT_HAPPY, now);

        drainDue();
        assertThat(faults.queryCallsByKey).doesNotContainKey(key(id));
        assertThat(saga(id).state()).isEqualTo(SagaState.SETTLEMENT_SENT);

        clock.advance(Duration.ofSeconds(31));
        runUntilQueried(id);

        awaitState(id, SagaState.DONE);
        assertThat(saga(id).resendCount()).isEqualTo(1);
        assertThat(sagas.history(id)).extracting(TransitionRecord::trigger).containsSubsequence(
                "SETTLEMENT_TIMED_OUT", "SETTLEMENT_NOT_SEEN", "SETTLEMENT_CONFIRMED");
    }

    @Test
    void doubleCompensationDoesNotDoubleCredit() {
        String acc = newAccount(100_000);
        UUID id = post(DemoBoletos.REJECT_150_66, acc);
        awaitState(id, SagaState.REJECTED);
        awaitReservation(id, "RELEASED");

        orchestrator.apply(id, Trigger.SETTLEMENT_CANCELLED);
        balance.release(new SagaMessage.ReleaseReservation(id));

        assertThat(saga(id).reason()).isEqualTo("SETTLEMENT_REJECTED");
        assertThat(balanceOf(acc)).isEqualTo(100_000);
    }

    @Test
    void concurrentRunsClaimDisjointSagas() throws Exception {
        List<UUID> ids = IntStream.range(0, 5).mapToObj(i -> parked77(newAccount(100_000))).toList();
        // Leftover parked sagas from other tests can fill a batch, so each thread loops until all five were queried.
        CountDownLatch start = new CountDownLatch(1);
        Runnable work = () -> {
            try {
                start.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            await().atMost(Duration.ofSeconds(30)).until(() -> {
                job.runOnce();
                return ids.stream().allMatch(id -> faults.queryCallsByKey.containsKey(key(id)));
            });
        };
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> a = pool.submit(work);
            Future<?> b = pool.submit(work);
            start.countDown();
            a.get();
            b.get();
        } finally {
            pool.shutdownNow();
        }

        for (UUID id : ids) {
            awaitState(id, SagaState.DONE);
            AtomicInteger calls = faults.queryCallsByKey.get(key(id));
            assertThat(calls.get()).isEqualTo(1);
        }
    }

    @Test
    void statusShowsAttemptsResendCountAndDeadline() {
        UUID parked = parked77(newAccount(100_000));
        jdbc.update("UPDATE mock_settlement SET status = 'IN_FLIGHT' WHERE settlement_key = ?", key(parked));
        runUntilQueried(parked);

        JsonNode s = status(parked);
        assertThat(s.get("status").asText()).isEqualTo("SETTLEMENT_UNKNOWN");
        assertThat(s.get("attempts").asInt()).isEqualTo(1);
        assertThat(s.get("resendCount").asInt()).isZero();
        assertThat(Instant.parse(s.get("deadline").asText())).isEqualTo(saga(parked).deadlineAt());

        UUID resent = post(DemoBoletos.RESEND_150_88, newAccount(100_000));
        awaitParked(resent);
        resilience.circuitBreaker().reset();
        runUntilQueried(resent);
        awaitState(resent, SagaState.DONE);
        assertThat(status(resent).get("resendCount").asInt()).isEqualTo(1);
    }
}
