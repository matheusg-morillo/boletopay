package com.boletopay.reconciliation;

import com.boletopay.saga.Saga;
import com.boletopay.saga.SagaOrchestrator;
import com.boletopay.saga.SagaRepository;
import com.boletopay.saga.Trigger;
import com.boletopay.settlement.domain.CancelResult;
import com.boletopay.settlement.domain.QueryResult;
import com.boletopay.settlement.application.SettlementQueries;
import com.boletopay.settlement.domain.SettlementUnavailableException;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class ReconciliationJob {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationJob.class);

    private final SagaRepository sagas;
    private final SagaOrchestrator orchestrator;
    private final SettlementQueries settlement;
    private final ReconciliationProperties props;
    private final Clock clock;

    public ReconciliationJob(SagaRepository sagas, SagaOrchestrator orchestrator, SettlementQueries settlement,
            ReconciliationProperties props, Clock clock) {
        this.sagas = sagas;
        this.orchestrator = orchestrator;
        this.settlement = settlement;
        this.props = props;
        this.clock = clock;
    }

    // Spring 6.1 does not parse "5s" in fixedDelayString, so convert with Boot's DurationStyle.
    @Scheduled(
            fixedDelayString =
                    "#{T(org.springframework.boot.convert.DurationStyle).detectAndParse('${reconciliation.interval:5s}').toMillis()}")
    void scheduled() {
        if (props.enabled()) {
            runOnce();
        }
    }

    /** Claims due sagas and resolves each one. Returns the number of sagas handled. */
    public int runOnce() {
        Instant now = clock.instant();
        List<Saga> claimed = sagas.claimDue(now, props.staleAfter(), props.lease(), props.batch());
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
        } catch (SettlementUnavailableException e) {
            if (pastDeadline) {
                log.error("Saga {} past deadline, settlement unreachable, funds held", saga.id());
            }
            orchestrator.recordInconclusive(saga.id());
        }
    }

    private void giveUp(Saga saga, String key) {
        CancelResult result = settlement.cancel(key);
        switch (result) {
            case CANCELLED -> orchestrator.apply(saga.id(), Trigger.SETTLEMENT_CANCELLED);
            case ALREADY_SETTLED -> orchestrator.apply(saga.id(), Trigger.SETTLEMENT_CONFIRMED);
            case ALREADY_REJECTED -> orchestrator.apply(saga.id(), Trigger.SETTLEMENT_REJECTED);
            case IN_FLIGHT -> orchestrator.recordInconclusive(saga.id());
        }
    }
}
