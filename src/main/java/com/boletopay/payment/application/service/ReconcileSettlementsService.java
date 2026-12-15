package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import com.boletopay.payment.application.port.in.SagaOrchestratorUseCase;

import com.boletopay.payment.application.port.out.CancelOutcome;
import com.boletopay.payment.application.port.out.SettlementStatusGateway;
import com.boletopay.payment.application.port.out.SettlementUnreachableException;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.Trigger;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/** Resolves parked and stale sagas by asking settlement what happened. Built in {@code PaymentConfig}. */
public class ReconcileSettlementsService implements ReconcileSettlementsUseCase {

    private static final Logger log = LoggerFactory.getLogger(ReconcileSettlementsService.class);

    /** How a run picks its sagas: stale SETTLEMENT_SENT age, claim lease and batch size. */
    public record Settings(Duration staleAfter, Duration lease, int batch) {}

    private final SagaRepository sagas;
    private final SagaOrchestratorUseCase orchestrator;
    private final SettlementStatusGateway settlement;
    private final Settings settings;
    private final Clock clock;

    public ReconcileSettlementsService(SagaRepository sagas, SagaOrchestratorUseCase orchestrator, SettlementStatusGateway settlement,
            Settings settings, Clock clock) {
        this.sagas = sagas;
        this.orchestrator = orchestrator;
        this.settlement = settlement;
        this.settings = settings;
        this.clock = clock;
    }

    /** Claims due sagas and resolves each one. Returns the number of sagas handled. */
    @Override
    public int runOnce() {
        Instant now = clock.instant();
        List<Saga> claimed = sagas.claimDue(now, settings.staleAfter(), settings.lease(), settings.batch());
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
