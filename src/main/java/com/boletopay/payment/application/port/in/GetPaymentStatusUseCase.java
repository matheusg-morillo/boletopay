package com.boletopay.payment.application.port.in;

import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.Saga;
import java.util.List;
import java.util.UUID;

public interface GetPaymentStatusUseCase {

    /** reservation is null when there is no visible reservation. */
    record PaymentStatus(Saga saga, String reservation, List<SagaRepository.TransitionRecord> history) {}

    /** @throws PaymentRejectedException WORKFLOW_NOT_FOUND */
    PaymentStatus status(UUID workflowId);
}
