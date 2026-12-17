package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.BalanceUnavailableException;
import com.boletopay.payment.application.port.in.GetPaymentStatusUseCase;
import com.boletopay.payment.application.port.in.PaymentRejectedException;
import com.boletopay.payment.application.port.in.PaymentRejection;
import com.boletopay.payment.application.port.out.ReservationStatusQuery;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.Saga;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class GetPaymentStatusService implements GetPaymentStatusUseCase {

  private static final Logger log = LoggerFactory.getLogger(GetPaymentStatusService.class);

  private final SagaRepository sagas;
  private final ReservationStatusQuery reservations;

  public GetPaymentStatusService(SagaRepository sagas, ReservationStatusQuery reservations) {
    this.sagas = sagas;
    this.reservations = reservations;
  }

  /** @throws PaymentRejectedException WORKFLOW_NOT_FOUND */
  @Override
  public PaymentStatus status(UUID workflowId) {
    Saga saga = sagas.findById(workflowId)
        .orElseThrow(() -> new PaymentRejectedException(PaymentRejection.WORKFLOW_NOT_FOUND));
    String reservation;
    try {
      reservation = reservations.statusOf(workflowId).orElse(null);
    } catch (BalanceUnavailableException e) {
      log.warn("Balance unavailable, reservation of {} reported as UNKNOWN", workflowId, e);
      reservation = "UNKNOWN";
    }
    return new PaymentStatus(saga, reservation, sagas.history(workflowId));
  }
}
