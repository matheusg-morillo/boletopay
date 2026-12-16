package com.boletopay.settlement.application.service;

import com.boletopay.settlement.application.port.in.SettlementFollowUpUseCase;
import com.boletopay.settlement.application.port.out.CallProtection;
import com.boletopay.settlement.application.port.out.SettlementProvider;
import com.boletopay.settlement.domain.SettlementUnavailableException;
import com.boletopay.shared.application.port.out.EventPublisher;
import com.boletopay.shared.messaging.SagaMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionOperations;

/** Answers queries and cancels from the orchestrator. Provider calls run outside any transaction. */
@Service
public class SettlementFollowUpService implements SettlementFollowUpUseCase {

    private static final Logger log = LoggerFactory.getLogger(SettlementFollowUpService.class);

    private final SettlementProvider client;
    private final CallProtection protection;
    private final EventPublisher outbox;
    private final TransactionOperations tx;

    public SettlementFollowUpService(SettlementProvider client, CallProtection protection, EventPublisher outbox,
            TransactionOperations tx) {
        this.client = client;
        this.protection = protection;
        this.outbox = outbox;
        this.tx = tx;
    }

    @Override
    public void query(SagaMessage.QuerySettlement cmd) {
        SagaMessage.SettlementStatus.Status status;
        try {
            status = SagaMessage.SettlementStatus.Status
                    .valueOf(protection.protect(() -> client.query(cmd.settlementKey())).name());
        } catch (SettlementUnavailableException e) {
            log.warn("Settlement query unreachable for key {}: {}", cmd.settlementKey(), e.getClass().getSimpleName());
            status = SagaMessage.SettlementStatus.Status.UNREACHABLE;
        }
        publish(new SagaMessage.SettlementStatus(cmd.sagaId(), status));
    }

    @Override
    public void cancel(SagaMessage.CancelSettlement cmd) {
        SagaMessage.SettlementCancelResult.Outcome outcome;
        try {
            outcome = SagaMessage.SettlementCancelResult.Outcome
                    .valueOf(protection.protect(() -> client.cancel(cmd.settlementKey())).name());
        } catch (SettlementUnavailableException e) {
            log.warn("Settlement cancel unreachable for key {}: {}", cmd.settlementKey(), e.getClass().getSimpleName());
            outcome = SagaMessage.SettlementCancelResult.Outcome.UNREACHABLE;
        }
        publish(new SagaMessage.SettlementCancelResult(cmd.sagaId(), outcome));
    }

    private void publish(SagaMessage message) {
        tx.executeWithoutResult(status -> outbox.append(message));
    }
}
