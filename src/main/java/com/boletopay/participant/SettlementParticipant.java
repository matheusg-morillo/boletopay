package com.boletopay.participant;

import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.application.EventPublisher;
import com.boletopay.settlement.SettleResult;
import com.boletopay.settlement.SettlementClient;
import com.boletopay.settlement.SettlementUnavailableException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionOperations;

@Service
public class SettlementParticipant {

    private static final Logger log = LoggerFactory.getLogger(SettlementParticipant.class);

    private final SettlementClient client;
    private final SettlementResilience resilience;
    private final EventPublisher outbox;
    private final TransactionOperations tx;

    public SettlementParticipant(SettlementClient client, SettlementResilience resilience, EventPublisher outbox,
            TransactionOperations tx) {
        this.client = client;
        this.resilience = resilience;
        this.outbox = outbox;
        this.tx = tx;
    }

    /** The HTTP call happens before any transaction opens; only the outbox write is transactional. */
    public void settle(SagaMessage.SettlePayment cmd) {
        SagaMessage reply;
        try {
            SettleResult result = resilience.execute(() -> client.settle(cmd.settlementKey(), cmd.amountCents()));
            reply = result == SettleResult.SETTLED
                    ? new SagaMessage.SettlementConfirmed(cmd.sagaId())
                    : new SagaMessage.SettlementRejected(cmd.sagaId());
        } catch (SettlementUnavailableException | CallNotPermittedException e) {
            log.warn("Settlement outcome unknown for key {}: {}", cmd.settlementKey(), e.getClass().getSimpleName());
            reply = new SagaMessage.SettlementOutcomeUnknown(cmd.sagaId());
        }
        SagaMessage message = reply;
        tx.executeWithoutResult(status -> outbox.append(message));
    }
}
