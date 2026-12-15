package com.boletopay.payment.application.port.in;

import com.boletopay.payment.domain.boleto.ParsedBoleto;
import com.boletopay.payment.domain.saga.Trigger;
import com.boletopay.shared.messaging.SagaMessage;
import java.util.UUID;

public interface SagaOrchestratorUseCase {

    record StartResult(UUID workflowId, boolean created) {}

    StartResult start(String idempotencyKey, String payerAccountId, ParsedBoleto boleto);

    void apply(UUID sagaId, Trigger trigger);

    void handle(SagaMessage event);

    void recordInconclusive(UUID sagaId);
}
