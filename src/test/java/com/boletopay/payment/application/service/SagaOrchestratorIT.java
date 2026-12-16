package com.boletopay.payment.application.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.Trigger;
import com.boletopay.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class SagaOrchestratorIT extends IntegrationTest {

    @Autowired SagaRepository sagas;
    @Autowired SagaOrchestratorService orchestrator;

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
}
