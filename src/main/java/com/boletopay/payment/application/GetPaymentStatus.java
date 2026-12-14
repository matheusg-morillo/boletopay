package com.boletopay.payment.application;

import com.boletopay.payment.application.port.ReservationStatusQuery;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaRepository;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class GetPaymentStatus {

    /** reservation is null when there is no visible reservation. */
    public record PaymentStatus(Saga saga, String reservation, List<SagaRepository.TransitionRecord> history) {}

    private final SagaRepository sagas;
    private final ReservationStatusQuery reservations;

    public GetPaymentStatus(SagaRepository sagas, ReservationStatusQuery reservations) {
        this.sagas = sagas;
        this.reservations = reservations;
    }

    /** @throws PaymentRejectedException WORKFLOW_NOT_FOUND */
    public PaymentStatus status(UUID workflowId) {
        Saga saga = sagas.findById(workflowId)
                .orElseThrow(() -> new PaymentRejectedException(PaymentRejection.WORKFLOW_NOT_FOUND));
        String reservation = reservations.statusOf(workflowId).orElse(null);
        return new PaymentStatus(saga, reservation, sagas.history(workflowId));
    }
}
