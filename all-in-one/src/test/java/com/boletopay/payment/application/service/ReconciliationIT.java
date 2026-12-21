package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.boletopay.balance.application.port.in.ReleaseReservationUseCase;
import com.boletopay.mockprovider.MockSettlementMode;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.TransitionRecord;
import com.boletopay.payment.domain.saga.Trigger;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.IntegrationTest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestClient;

class ReconciliationIT extends IntegrationTest {

  private static final long AMOUNT_HAPPY = 15_000;

  @Autowired
  ReconcileSettlementsUseCase job;
  @Autowired
  SagaOrchestratorService orchestrator;
  @Autowired
  SagaRepository sagas;
  @Autowired
  ReleaseReservationUseCase balance;
  @Autowired
  JdbcTemplate jdbc;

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

  /**
   * Settlement gave up on the call, so the saga is due for reconciliation now
   * instead of after acceptTimeout.
   */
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

  private int queryCalls(UUID id) {
    AtomicInteger calls = faults.queryCallsByKey.get(key(id));
    return calls == null ? 0 : calls.get();
  }

  /**
   * Leftover sagas from other tests can fill a batch, so run passes (without
   * moving the clock) until settlement
   * was asked about this test's saga one more time. The reply is still on its way
   * when this returns.
   */
  private void runUntilQueried(UUID id) {
    int before = queryCalls(id);
    await().atMost(Duration.ofSeconds(30)).until(() -> {
      job.runOnce();
      return queryCalls(id) > before;
    });
  }

  /**
   * Runs passes until the saga satisfies {@code done}. For an unreachable
   * settlement: leftover sagas' failed
   * queries can open the breaker, so the provider may never be called and only
   * the reply proves the query ran.
   */
  private void runUntil(UUID id, Predicate<Saga> done) {
    await().atMost(Duration.ofSeconds(30)).until(() -> {
      job.runOnce();
      return done.test(saga(id));
    });
  }

  private UUID parkedResponseLost(String account) {
    mockSettlement.mode(MockSettlementMode.LOSE_RESPONSE);
    UUID id = post(DemoBoletos.HAPPY_150_00, account);
    awaitParked(id);
    mockSettlement.mode(MockSettlementMode.SETTLE);
    // Parking hangs settle calls past the timeout, which can trip the breaker and
    // mask the mock from later calls.
    resilience.circuitBreaker().reset();
    return id;
  }

  /**
   * Parks a happy-amount saga because settlement is unreachable, so the mock
   * never sees the key.
   */
  private UUID parkedNeverSeen(String account) {
    faults.unreachable.set(true);
    UUID id = post(DemoBoletos.HAPPY_150_00, account);
    awaitParked(id);
    resilience.circuitBreaker().reset();
    return id;
  }

  /**
   * A row settlement accepted but has not resolved, and never will on its own.
   */
  private void insertUnresolvedInFlight(UUID id) {
    OffsetDateTime now = OffsetDateTime.now(clock);
    jdbc.update("""
        INSERT INTO mock_settlement (settlement_key, status, outcome, accepted_at, amount_cents, updated_at)
        VALUES (?, 'IN_FLIGHT', NULL, ?, ?, ?)""", key(id), now, AMOUNT_HAPPY, now);
  }

  @Test
  void lostResponseReconcilesToDoneAndCaptures() {
    String acc = newAccount(100_000);
    UUID id = parkedResponseLost(acc);

    driveUntil(id, SagaState.DONE);

    awaitReservation(id, "CAPTURED");
    assertThat(balanceOf(acc)).isEqualTo(100_000 - AMOUNT_HAPPY);
  }

  @Test
  void queryRejectedMovesToRejectedAndReleases() {
    String acc = newAccount(100_000);
    UUID id = parkedResponseLost(acc);
    jdbc.update("UPDATE mock_settlement SET outcome = 'REJECTED' WHERE settlement_key = ?", key(id));

    driveUntil(id, SagaState.REJECTED);

    awaitReservation(id, "RELEASED");
    assertThat(saga(id).reason()).isEqualTo("SETTLEMENT_REJECTED");
    assertThat(balanceOf(acc)).isEqualTo(100_000);
  }

  @Test
  void inFlightKeepsPollingWithFundsHeld() {
    UUID id = parkedResponseLost(newAccount(100_000));
    jdbc.update("UPDATE mock_settlement SET outcome = NULL WHERE settlement_key = ?", key(id));
    runUntilQueried(id);
    await().atMost(Duration.ofSeconds(30)).untilAsserted(
        () -> assertThat(saga(id).state()).isEqualTo(SagaState.SETTLEMENT_SENT));

    clock.advance(Duration.ofSeconds(2));
    runUntilQueried(id);

    Instant nextPoll = clock.instant().truncatedTo(ChronoUnit.MICROS).plusSeconds(2);
    await().atMost(Duration.ofSeconds(30)).untilAsserted(
        () -> assertThat(saga(id).nextAttemptAt()).isEqualTo(nextPoll));
    Saga s = saga(id);
    assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_SENT);
    assertThat(s.attempts()).isZero();
    assertThat(reservationStatus(id)).isEqualTo("HELD");
  }

  @Test
  void inFlightPastDeadlineBacksOffWithFundsHeld() {
    UUID id = parkedResponseLost(newAccount(100_000));
    jdbc.update("UPDATE mock_settlement SET outcome = NULL WHERE settlement_key = ?", key(id));
    runUntilQueried(id);
    await().atMost(Duration.ofSeconds(30)).untilAsserted(
        () -> assertThat(saga(id).state()).isEqualTo(SagaState.SETTLEMENT_SENT));
    clock.advance(Duration.ofMinutes(31));

    runUntil(id, s -> s.attempts() == 1);
    Instant firstBackoff = clock.instant().truncatedTo(ChronoUnit.MICROS).plusSeconds(10);
    assertThat(saga(id).nextAttemptAt()).isEqualTo(firstBackoff);

    clock.advance(Duration.ofSeconds(10));
    runUntil(id, s -> s.attempts() == 2);
    Instant secondBackoff = clock.instant().truncatedTo(ChronoUnit.MICROS).plusSeconds(20);
    assertThat(saga(id).nextAttemptAt()).isEqualTo(secondBackoff);

    assertThat(saga(id).state()).isEqualTo(SagaState.SETTLEMENT_SENT);
    assertThat(reservationStatus(id)).isEqualTo("HELD");
  }

  @Test
  void lateAcceptanceInUnknownMovesToSent() {
    UUID id = parkedNeverSeen(newAccount(100_000));
    insertUnresolvedInFlight(id);
    faults.unreachable.set(false);

    runUntilQueried(id);

    await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
      Saga s = saga(id);
      assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_SENT);
      assertThat(s.lastTrigger()).isEqualTo("SETTLEMENT_ACCEPTED");
    });
    assertThat(saga(id).resendCount()).isZero();
    assertThat(reservationStatus(id)).isEqualTo("HELD");
  }

  @Test
  void neverSeenResendsSameKeyAndReachesDone() {
    UUID id = parkedNeverSeen(newAccount(100_000));
    faults.unreachable.set(false);
    String keyBefore = saga(id).settlementKey();

    driveUntil(id, SagaState.DONE);

    Saga s = saga(id);
    assertThat(s.resendCount()).isEqualTo(1);
    assertThat(s.settlementKey()).isEqualTo(keyBefore).isEqualTo(key(id));
    assertThat(sagas.history(id)).extracting(TransitionRecord::trigger).containsSubsequence(
        "SETTLEMENT_OUTCOME_UNKNOWN", "SETTLEMENT_NOT_SEEN", "SETTLEMENT_ACCEPTED", "SETTLEMENT_CONFIRMED");
    assertThat(jdbc.queryForObject("SELECT count(*) FROM mock_settlement WHERE settlement_key = ?",
        Integer.class, key(id))).isEqualTo(1);
  }

  @Test
  void resendSkippedWhileSettlePaymentStillUnsent() {
    UUID id = parkedResponseLost(newAccount(100_000));
    poller.pause();
    try {
      orchestrator.apply(id, Trigger.SETTLEMENT_NOT_SEEN);
      orchestrator.apply(id, Trigger.SETTLEMENT_TIMED_OUT);
      orchestrator.apply(id, Trigger.SETTLEMENT_NOT_SEEN);

      assertThat(jdbc.queryForObject("""
          SELECT count(*) FROM outbox
          WHERE saga_id = ? AND message_type = 'SettlePayment' AND status = 'PENDING'""",
          Integer.class, id)).isEqualTo(1);
      assertThat(saga(id).state()).isEqualTo(SagaState.RESERVED_BALANCE);
      assertThat(saga(id).resendCount()).isEqualTo(2);
    } finally {
      poller.resume();
    }
    // The mock's mode is shared: a SettlePayment left pending would reach it during another test.
    driveUntil(id, SagaState.DONE);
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

    faults.settle(key(id), AMOUNT_HAPPY);
    orchestrator.handle(new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.REJECTED));

    assertThat(mockStatus(key(id))).isEqualTo("CANCELLED");
    assertThat(saga(id).state()).isEqualTo(SagaState.REJECTED);
    assertThat(saga(id).reason()).isEqualTo("SETTLEMENT_ABANDONED");
    assertThat(balanceOf(acc)).isEqualTo(100_000);
  }

  @Test
  void pastDeadlineUnreachableStaysParkedWithFundsHeld() {
    UUID id = parkedNeverSeen(newAccount(100_000));
    clock.advance(Duration.ofMinutes(31));

    runUntil(id, s -> s.attempts() == 1);

    assertThat(saga(id).state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
    assertThat(reservationStatus(id)).isEqualTo("HELD");
    assertThat(jdbc.queryForObject(
        "SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = 'CancelSettlement'",
        Integer.class, id)).isZero();
  }

  @Test
  void missingAcceptanceTimesOutToUnknown() {
    poller.pause();
    UUID id = post(DemoBoletos.HAPPY_150_00, newAccount(100_000));
    dispatchUntilBalanceReserved(id);
    awaitState(id, SagaState.RESERVED_BALANCE);

    clock.advance(Duration.ofSeconds(30));
    runUntil(id, s -> s.state() == SagaState.SETTLEMENT_UNKNOWN);

    Saga s = saga(id);
    assertThat(s.lastTrigger()).isEqualTo("SETTLEMENT_TIMED_OUT");
    assertThat(s.attempts()).isZero();
    assertThat(reservationStatus(id)).isEqualTo("HELD");
    // The SettlePayment was never published, so settlement never saw the key.
    assertThat(jdbc.queryForObject("""
        SELECT count(*) FROM outbox
        WHERE saga_id = ? AND message_type = 'SettlePayment' AND status = 'PENDING'""",
        Integer.class, id)).isEqualTo(1);
    assertThat(jdbc.queryForObject("SELECT count(*) FROM mock_settlement WHERE settlement_key = ?",
        Integer.class, key(id))).isZero();

    // The mock's mode is shared: a SettlePayment left pending would reach it during another test.
    poller.resume();
    driveUntil(id, SagaState.DONE);
  }

  @Test
  void doubleCompensationDoesNotDoubleCredit() {
    String acc = newAccount(100_000);
    mockSettlement.mode(MockSettlementMode.REJECT);
    UUID id = post(DemoBoletos.HAPPY_150_00, acc);
    driveUntil(id, SagaState.REJECTED);
    awaitReservation(id, "RELEASED");

    orchestrator.apply(id, Trigger.SETTLEMENT_CANCELLED);
    balance.release(new SagaMessage.ReleaseReservation(id));

    assertThat(saga(id).reason()).isEqualTo("SETTLEMENT_REJECTED");
    assertThat(balanceOf(acc)).isEqualTo(100_000);
  }

  @Test
  void concurrentRunsClaimDisjointSagas() throws Exception {
    List<UUID> ids = IntStream.range(0, 5).mapToObj(i -> parkedResponseLost(newAccount(100_000))).toList();
    // Leftover parked sagas from other tests can fill a batch, so each thread loops
    // until all five were queried.
    // Neither thread moves the clock, so a saga can only be queried twice if both
    // threads claimed it.
    CountDownLatch start = new CountDownLatch(1);
    Runnable work = () -> {
      try {
        start.await();
      } catch (InterruptedException e) {
        throw new IllegalStateException(e);
      }
      await().atMost(Duration.ofSeconds(30)).until(() -> {
        job.runOnce();
        return ids.stream().allMatch(id -> queryCalls(id) > 0);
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

    // Once each reply is in, no further query for these sagas can still be on its
    // way.
    for (UUID id : ids) {
      await().atMost(Duration.ofSeconds(30)).untilAsserted(
          () -> assertThat(saga(id).state()).isIn(SagaState.SETTLEMENT_SENT, SagaState.DONE));
    }
    assertThat(ids).allSatisfy(id -> assertThat(queryCalls(id)).isEqualTo(1));

    for (UUID id : ids) {
      driveUntil(id, SagaState.DONE);
    }
  }

  @Test
  void statusShowsAttemptsResendCountAndDeadline() {
    UUID parked = parkedNeverSeen(newAccount(100_000));
    runUntil(parked, s -> s.attempts() == 1);

    JsonNode s = status(parked);
    assertThat(s.get("status").asText()).isEqualTo("SETTLEMENT_UNKNOWN");
    assertThat(s.get("attempts").asInt()).isEqualTo(1);
    assertThat(s.get("resendCount").asInt()).isZero();
    assertThat(Instant.parse(s.get("deadline").asText())).isEqualTo(saga(parked).deadlineAt());

    faults.unreachable.set(false);
    resilience.circuitBreaker().reset();
    driveUntil(parked, SagaState.DONE);
    assertThat(status(parked).get("resendCount").asInt()).isEqualTo(1);
  }
}
