package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import com.boletopay.payment.application.port.out.CancelOutcome;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.application.port.out.SettlementStatusGateway;
import com.boletopay.payment.application.port.out.SettlementUnreachableException;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.Trigger;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Times out SETTLEMENT_SENT sagas whose answer never came, then resolves SETTLEMENT_UNKNOWN sagas that are due a
 * check by asking settlement what happened. Built in {@code PaymentConfig}.
 */
public class ReconcileSettlementsService implements ReconcileSettlementsUseCase {

    private static final Logger log = LoggerFactory.getLogger(ReconcileSettlementsService.class);

    /** How a run claims its sagas: lease length and batch size. */
    public record Settings(Duration lease, int batch) {}

    private final SagaRepository sagas;
    private final SagaOrchestratorService orchestrator;
    private final SettlementStatusGateway settlement;
    private final Settings settings;
    private final Clock clock;

    public ReconcileSettlementsService(SagaRepository sagas, SagaOrchestratorService orchestrator, SettlementStatusGateway settlement,
            Settings settings, Clock clock) {
        this.sagas = sagas;
        this.orchestrator = orchestrator;
        this.settlement = settlement;
        this.settings = settings;
        this.clock = clock;
    }

    /** Times out overdue sends, then claims due sagas and resolves each one. Returns the number of sagas claimed. */
    @Override
    public int runOnce() {
        timeOutUnanswered();
        // Read after the timeouts, which make their sagas due at the orchestrator's now: this run claims them too.
        Instant now = clock.instant();
        List<Saga> claimed = sagas.claimDue(now, settings.lease(), settings.batch());
        for (Saga saga : claimed) {
            MDC.put("sagaId", saga.id().toString());
            try {
                reconcile(saga, now);
            } catch (RuntimeException e) {
                log.error("Reconciliation failed for saga {}, lease will expire and it will be retried", saga.id(), e);
            } finally {
                MDC.remove("sagaId");
            }
        }
        return claimed.size();
    }

    /**
     * Not claimed: two instances may both apply the timeout, and the second finds the saga past SETTLEMENT_SENT and
     * is ignored by the transition table. A late answer racing the timeout is serialized by the row lock.
     */
    private void timeOutUnanswered() {
        for (UUID id : sagas.findTimedOut(clock.instant(), settings.batch())) {
            try {
                orchestrator.apply(id, Trigger.SETTLEMENT_TIMED_OUT);
            } catch (RuntimeException e) {
                log.error("Timing out saga {} failed, the next run retries", id, e);
            }
        }
    }

    private void reconcile(Saga saga, Instant now) {
        boolean pastDeadline = !now.isBefore(saga.deadlineAt());
        String key = saga.settlementKey();
        try {
            switch (settlement.query(key)) {
                case SETTLED -> orchestrator.apply(saga.id(), Trigger.SETTLEMENT_CONFIRMED);
                case REJECTED -> orchestrator.apply(saga.id(), Trigger.SETTLEMENT_REJECTED);
                case IN_FLIGHT -> orchestrator.recordInconclusive(saga.id());
                case NEVER_SEEN -> {
                    if (pastDeadline) {
                        giveUp(saga, key);
                    } else {
                        orchestrator.apply(saga.id(), Trigger.SETTLEMENT_NOT_SEEN);
                    }
                }
            }
        } catch (SettlementUnreachableException e) {
            if (pastDeadline) {
                log.error("Saga {} past deadline, settlement unreachable, funds held", saga.id());
            }
            orchestrator.recordInconclusive(saga.id());
        }
    }

    private void giveUp(Saga saga, String key) {
        CancelOutcome result = settlement.cancel(key);
        switch (result) {
            case CANCELLED -> orchestrator.apply(saga.id(), Trigger.SETTLEMENT_CANCELLED);
            case ALREADY_SETTLED -> orchestrator.apply(saga.id(), Trigger.SETTLEMENT_CONFIRMED);
            case ALREADY_REJECTED -> orchestrator.apply(saga.id(), Trigger.SETTLEMENT_REJECTED);
            case IN_FLIGHT -> orchestrator.recordInconclusive(saga.id());
        }
    }
}
