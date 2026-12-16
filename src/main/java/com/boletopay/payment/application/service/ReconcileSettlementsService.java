package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.Saga;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Claims sagas that are waiting on settlement (RESERVED_BALANCE, SETTLEMENT_SENT, SETTLEMENT_UNKNOWN) and hands each
 * to {@link SagaOrchestratorService#followUp}. It never calls settlement: queries go out through the outbox and
 * their replies come back as messages. Built in {@code PaymentConfig}.
 */
public class ReconcileSettlementsService implements ReconcileSettlementsUseCase {

    private static final Logger log = LoggerFactory.getLogger(ReconcileSettlementsService.class);

    /** How a run claims its sagas: lease length and batch size. */
    public record Settings(Duration lease, int batch) {}

    private final SagaRepository sagas;
    private final SagaOrchestratorService orchestrator;
    private final Settings settings;
    private final Clock clock;

    public ReconcileSettlementsService(SagaRepository sagas, SagaOrchestratorService orchestrator, Settings settings,
            Clock clock) {
        this.sagas = sagas;
        this.orchestrator = orchestrator;
        this.settings = settings;
        this.clock = clock;
    }

    /** Claims due sagas and follows each one up. Returns the number of sagas claimed. */
    @Override
    public int runOnce() {
        List<Saga> claimed = sagas.claimDue(clock.instant(), settings.lease(), settings.batch());
        for (Saga saga : claimed) {
            MDC.put("sagaId", saga.id().toString());
            try {
                orchestrator.followUp(saga.id());
            } catch (RuntimeException e) {
                log.error("Follow-up failed for saga {}, lease will expire and it will be retried", saga.id(), e);
            } finally {
                MDC.remove("sagaId");
            }
        }
        return claimed.size();
    }
}
