package com.boletopay.settlement.application.service;

import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.application.port.out.EventPublisher;
import com.boletopay.settlement.domain.SettleResult;
import com.boletopay.settlement.application.port.out.CallProtection;
import com.boletopay.settlement.application.port.out.SettlementProvider;
import com.boletopay.settlement.domain.SettlementUnavailableException;
import com.boletopay.settlement.application.port.in.SettlePaymentUseCase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionOperations;

@Service
public class SettlePaymentService implements SettlePaymentUseCase {

    private static final Logger log = LoggerFactory.getLogger(SettlePaymentService.class);

    private final SettlementProvider client;
    private final CallProtection protection;
    private final EventPublisher outbox;
    private final TransactionOperations tx;

    public SettlePaymentService(SettlementProvider client, CallProtection protection, EventPublisher outbox,
            TransactionOperations tx) {
        this.client = client;
        this.protection = protection;
        this.outbox = outbox;
        this.tx = tx;
    }

    /** The HTTP call happens before any transaction opens; only the outbox write is transactional. */
    @Override
    public void settle(SagaMessage.SettlePayment cmd) {
        SagaMessage reply;
        try {
            SettleResult result = protection.protect(() -> client.settle(cmd.settlementKey(), cmd.amountCents()));
            reply = result == SettleResult.SETTLED
                    ? new SagaMessage.SettlementConfirmed(cmd.sagaId())
                    : new SagaMessage.SettlementRejected(cmd.sagaId());
        } catch (SettlementUnavailableException e) {
            log.warn("Settlement outcome unknown for key {}: {}", cmd.settlementKey(), e.getClass().getSimpleName());
            reply = new SagaMessage.SettlementOutcomeUnknown(cmd.sagaId());
        }
        SagaMessage message = reply;
        tx.executeWithoutResult(status -> outbox.append(message));
    }
}
