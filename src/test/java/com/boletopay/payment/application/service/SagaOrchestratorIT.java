package com.boletopay.payment.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.Trigger;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.messaging.SagaMessage.SettlementCancelResult.Outcome;
import com.boletopay.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

class SagaOrchestratorIT extends IntegrationTest {

    @Autowired SagaRepository sagas;
    @Autowired SagaOrchestratorService orchestrator;
    @Autowired JdbcTemplate jdbc;

    @Test
    void acceptanceTimeoutAndResendFollowOneStepEach() {
        UUID id = insertValidated();
        UUID second = insertValidated();
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        // Keeps SettlePayment in the outbox, so no settlement answer moves the sagas between the calls below.
        poller.pause();
        try {
            orchestrator.apply(id, Trigger.BALANCE_RESERVED);
            Saga s = sagas.findById(id).orElseThrow();
            assertThat(s.state()).isEqualTo(SagaState.RESERVED_BALANCE);
            assertThat(s.settlementKey()).isEqualTo("stl-" + id);
            assertThat(s.nextAttemptAt()).isEqualTo(now.plusSeconds(30));
            var last = sagas.history(id).getLast();
            assertThat(last.from()).isEqualTo(SagaState.VALIDATED);
            assertThat(last.to()).isEqualTo(SagaState.RESERVED_BALANCE);

            orchestrator.apply(id, Trigger.SETTLEMENT_ACCEPTED);
            s = sagas.findById(id).orElseThrow();
            assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_SENT);
            assertThat(s.nextAttemptAt()).isEqualTo(now.plusSeconds(2));

            orchestrator.apply(second, Trigger.BALANCE_RESERVED);
            clock.advance(Duration.ofSeconds(40));
            Instant later = clock.instant().truncatedTo(ChronoUnit.MICROS);
            orchestrator.apply(second, Trigger.SETTLEMENT_TIMED_OUT);
            s = sagas.findById(second).orElseThrow();
            assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
            assertThat(s.nextAttemptAt()).isEqualTo(later);
            assertThat(s.attempts()).isZero();

            orchestrator.apply(second, Trigger.SETTLEMENT_NOT_SEEN);
            s = sagas.findById(second).orElseThrow();
            assertThat(s.state()).isEqualTo(SagaState.RESERVED_BALANCE);
            assertThat(s.resendCount()).isEqualTo(1);
            assertThat(s.nextAttemptAt()).isEqualTo(later.plusSeconds(30));
        } finally {
            poller.resume();
        }
    }

    private UUID insertValidated() {
        UUID id = UUID.randomUUID();
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        sagas.insert(new Saga(id, SagaState.VALIDATED, null, "BARCODE_VALIDATED", "0", 15_000, "ACC", null, 0, 0,
                null, now.plusSeconds(1800), now.minusSeconds(60), now.minusSeconds(30)));
        return id;
    }

    @Test
    void inconclusiveBacksOffExponentiallyAfterOutcomeUnknown() {
        // Inserted directly, not started over HTTP: a real payment keeps settling in the background, and its
        // confirmation could move the saga to DONE between the calls below.
        UUID id = UUID.randomUUID();
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        sagas.insert(new Saga(id, SagaState.RESERVED_BALANCE, null, "BALANCE_RESERVED", "0", 15_000, "ACC",
                "stl-" + id, 0, 0, now.plusSeconds(30), now.plusSeconds(1800), now.minusSeconds(60),
                now.minusSeconds(30)));

        orchestrator.apply(id, Trigger.SETTLEMENT_OUTCOME_UNKNOWN);
        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
        assertThat(s.attempts()).isZero();
        assertThat(s.nextAttemptAt()).isEqualTo(clock.instant().truncatedTo(ChronoUnit.MICROS));

        orchestrator.recordInconclusive(id);
        s = sagas.findById(id).orElseThrow();
        assertThat(s.attempts()).isEqualTo(1);
        assertThat(s.nextAttemptAt()).isEqualTo(clock.instant().truncatedTo(ChronoUnit.MICROS).plusSeconds(10));
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);

        orchestrator.recordInconclusive(id);
        s = sagas.findById(id).orElseThrow();
        assertThat(s.attempts()).isEqualTo(2);
        assertThat(s.nextAttemptAt()).isEqualTo(clock.instant().truncatedTo(ChronoUnit.MICROS).plusSeconds(20));
    }

    @Test
    void inconclusiveIsNoOpOnTerminalSaga() {
        UUID id = UUID.randomUUID();
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        sagas.insert(new Saga(id, SagaState.DONE, null, "SETTLEMENT_CONFIRMED", "0", 100, "ACC", "stl-" + id, 2, 0,
                now.minusSeconds(60), now.plusSeconds(1800), now.minusSeconds(120), now.minusSeconds(30)));
        Saga before = sagas.findById(id).orElseThrow();

        orchestrator.recordInconclusive(id);

        assertThat(sagas.findById(id).orElseThrow()).isEqualTo(before);
    }

    // --- Asynchronous settlement: follow-up step and replies ---

    @Test
    void followUpTimesOutReservedBalance() {
        poller.pause();
        UUID id = insert(SagaState.RESERVED_BALANCE, deadlineAhead());

        orchestrator.followUp(id);

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
        assertThat(s.lastTrigger()).isEqualTo("SETTLEMENT_TIMED_OUT");
        assertThat(s.nextAttemptAt()).isEqualTo(now());
        assertThat(outboxCount(id, "ReleaseReservation")).isZero();
    }

    @Test
    void followUpQueriesOncePerUnsentQuery() {
        poller.pause();
        UUID id = insert(SagaState.SETTLEMENT_SENT, deadlineAhead());
        Saga before = sagas.findById(id).orElseThrow();

        orchestrator.followUp(id);
        orchestrator.followUp(id);

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_SENT);
        assertThat(s.lastTrigger()).isEqualTo(before.lastTrigger());
        assertThat(s.nextAttemptAt()).isEqualTo(before.nextAttemptAt());
        assertThat(outboxCount(id, "QuerySettlement")).isEqualTo(1);
    }

    @Test
    void inFlightInSentReschedulesByPollInterval() {
        poller.pause();
        UUID id = insert(SagaState.SETTLEMENT_SENT, deadlineAhead(), 3);

        orchestrator.handle(new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.IN_FLIGHT));

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_SENT);
        assertThat(s.lastTrigger()).isEqualTo("SETTLEMENT_ACCEPTED");
        assertThat(s.nextAttemptAt()).isEqualTo(now().plusSeconds(2));
        assertThat(s.attempts()).isZero();
        assertThat(outboxCount(id, "SettlePayment")).isZero();
    }

    @Test
    void inFlightInUnknownMovesToSent() {
        poller.pause();
        UUID id = insert(SagaState.SETTLEMENT_UNKNOWN, deadlineAhead());

        orchestrator.handle(new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.IN_FLIGHT));

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_SENT);
        assertThat(s.lastTrigger()).isEqualTo("SETTLEMENT_ACCEPTED");
        assertThat(s.nextAttemptAt()).isEqualTo(now().plusSeconds(2));
        assertThat(outboxCount(id, "SettlePayment")).isZero();
    }

    @Test
    void duplicateSettledCapturesOnce() {
        poller.pause();
        UUID id = insert(SagaState.SETTLEMENT_SENT, deadlineAhead());
        var settled = new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.SETTLED);

        orchestrator.handle(settled);
        orchestrator.handle(settled);

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.DONE);
        assertThat(s.lastTrigger()).isEqualTo("SETTLEMENT_CONFIRMED");
        assertThat(outboxCount(id, "CaptureReservation")).isEqualTo(1);
        assertThat(outboxCount(id, "ReleaseReservation")).isZero();
    }

    @Test
    void lateAcceptanceAfterTimeoutDoesNotResend() {
        poller.pause();
        UUID id = insertValidated();
        orchestrator.apply(id, Trigger.BALANCE_RESERVED);
        assertThat(outboxCount(id, "SettlePayment")).isEqualTo(1);

        orchestrator.followUp(id);
        assertThat(sagas.findById(id).orElseThrow().state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
        orchestrator.handle(new SagaMessage.SettlementAccepted(id));

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_SENT);
        assertThat(s.lastTrigger()).isEqualTo("SETTLEMENT_ACCEPTED");
        assertThat(s.nextAttemptAt()).isEqualTo(now().plusSeconds(2));
        assertThat(outboxCount(id, "SettlePayment")).isEqualTo(1);
        assertThat(s.resendCount()).isZero();
    }

    @Test
    void inFlightWhileWaitingRestartsBackoff() {
        poller.pause();
        UUID id = insert(SagaState.SETTLEMENT_SENT, deadlineAhead());
        var unreachable = new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.UNREACHABLE);
        var inFlight = new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.IN_FLIGHT);

        orchestrator.handle(unreachable);
        assertThat(sagas.findById(id).orElseThrow().attempts()).isEqualTo(1);
        orchestrator.handle(inFlight);
        assertThat(sagas.findById(id).orElseThrow().attempts()).isZero();
        orchestrator.handle(unreachable);

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.attempts()).isEqualTo(1);
        assertThat(s.nextAttemptAt()).isEqualTo(now().plusSeconds(10));
    }

    @Test
    void acceptanceFromUnknownRestartsBackoff() {
        poller.pause();
        UUID id = insert(SagaState.SETTLEMENT_UNKNOWN, deadlineAhead(), 3);

        orchestrator.handle(new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.IN_FLIGHT));

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_SENT);
        assertThat(s.attempts()).isZero();
    }

    @Test
    void unreachableInSentBacksOff() {
        poller.pause();
        UUID id = insert(SagaState.SETTLEMENT_SENT, deadlineAhead());

        orchestrator.handle(new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.UNREACHABLE));

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_SENT);
        assertThat(s.lastTrigger()).isEqualTo("SETTLEMENT_ACCEPTED");
        assertThat(s.attempts()).isEqualTo(1);
        assertThat(s.nextAttemptAt()).isEqualTo(now().plusSeconds(10));
        assertThat(outboxCount(id, "ReleaseReservation")).isZero();
    }

    @Test
    void neverSeenPastDeadlineSendsCancel() {
        poller.pause();
        UUID id = insert(SagaState.SETTLEMENT_UNKNOWN, now().minusSeconds(1));
        Saga before = sagas.findById(id).orElseThrow();
        var neverSeen = new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.NEVER_SEEN);

        orchestrator.handle(neverSeen);
        orchestrator.handle(neverSeen);

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
        assertThat(s.lastTrigger()).isEqualTo(before.lastTrigger());
        assertThat(s.nextAttemptAt()).isEqualTo(before.nextAttemptAt());
        assertThat(outboxCount(id, "CancelSettlement")).isEqualTo(1);
        assertThat(outboxCount(id, "SettlePayment")).isZero();
        assertThat(outboxCount(id, "ReleaseReservation")).isZero();
    }

    @Test
    void inFlightPastDeadlineKeepsPolling() {
        poller.pause();
        UUID id = insert(SagaState.SETTLEMENT_SENT, now().minusSeconds(1));

        orchestrator.handle(new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.IN_FLIGHT));

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_SENT);
        assertThat(s.lastTrigger()).isEqualTo("SETTLEMENT_ACCEPTED");
        assertThat(s.nextAttemptAt()).isEqualTo(now().plusSeconds(2));
        assertThat(outboxCount(id, "CancelSettlement")).isZero();
    }

    static Stream<Arguments> cancelOutcomes() {
        return Stream.of(
                Arguments.of(Outcome.CANCELLED, SagaState.REJECTED, "SETTLEMENT_CANCELLED", "SETTLEMENT_ABANDONED",
                        "ReleaseReservation"),
                Arguments.of(Outcome.ALREADY_SETTLED, SagaState.DONE, "SETTLEMENT_CONFIRMED", null,
                        "CaptureReservation"),
                Arguments.of(Outcome.ALREADY_REJECTED, SagaState.REJECTED, "SETTLEMENT_REJECTED",
                        "SETTLEMENT_REJECTED", "ReleaseReservation"),
                // Inconclusive cancel: funds stay held, the saga backs off and asks again.
                Arguments.of(Outcome.IN_FLIGHT, SagaState.SETTLEMENT_UNKNOWN, "SETTLEMENT_TIMED_OUT", null, null),
                Arguments.of(Outcome.UNREACHABLE, SagaState.SETTLEMENT_UNKNOWN, "SETTLEMENT_TIMED_OUT", null, null));
    }

    @ParameterizedTest
    @MethodSource("cancelOutcomes")
    void cancelOutcomesMapToTerminalStates(Outcome outcome, SagaState state, String lastTrigger, String reason,
            String effectMessage) {
        poller.pause();
        UUID id = insert(SagaState.SETTLEMENT_UNKNOWN, now().minusSeconds(1));

        orchestrator.handle(new SagaMessage.SettlementCancelResult(id, outcome));

        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(state);
        assertThat(s.lastTrigger()).isEqualTo(lastTrigger);
        assertThat(s.reason()).isEqualTo(reason);
        if (effectMessage == null) {
            assertThat(s.attempts()).isEqualTo(1);
            assertThat(s.nextAttemptAt()).isEqualTo(now().plusSeconds(10));
            assertThat(outboxCount(id, "ReleaseReservation")).isZero();
            assertThat(outboxCount(id, "CaptureReservation")).isZero();
        } else {
            assertThat(outboxCount(id, effectMessage)).isEqualTo(1);
        }
    }

    private Instant now() {
        return clock.instant().truncatedTo(ChronoUnit.MICROS);
    }

    private Instant deadlineAhead() {
        return now().plusSeconds(1800);
    }

    private UUID insert(SagaState state, Instant deadlineAt) {
        return insert(state, deadlineAt, 0);
    }

    /** Inserts a saga as if it had just entered {@code state}; lastTrigger is a plausible way in. */
    private UUID insert(SagaState state, Instant deadlineAt, int attempts) {
        UUID id = UUID.randomUUID();
        String lastTrigger = switch (state) {
            case RESERVED_BALANCE -> "BALANCE_RESERVED";
            case SETTLEMENT_SENT -> "SETTLEMENT_ACCEPTED";
            case SETTLEMENT_UNKNOWN -> "SETTLEMENT_TIMED_OUT";
            default -> throw new IllegalArgumentException(state.name());
        };
        sagas.insert(new Saga(id, state, null, lastTrigger, "0", 15_000, "ACC", "stl-" + id, attempts, 0,
                now().plusSeconds(5), deadlineAt, now().minusSeconds(60), now().minusSeconds(30)));
        return id;
    }

    private int outboxCount(UUID sagaId, String messageType) {
        return jdbc.queryForObject("SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = ?",
                Integer.class, sagaId, messageType);
    }
}
