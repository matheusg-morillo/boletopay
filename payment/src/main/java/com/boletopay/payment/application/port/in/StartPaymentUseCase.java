package com.boletopay.payment.application.port.in;

import java.util.UUID;

public interface StartPaymentUseCase {

  /**
   * state is RECEIVED when created, otherwise the current state of the original
   * saga.
   */
  record Result(UUID workflowId, boolean created, String state) {
  }

  /**
   * @throws com.boletopay.payment.domain.boleto.InvalidBoletoException when the
   *                                                                    code does
   *                                                                    not parse
   * @throws PaymentRejectedException                                   AMOUNT_NOT_MONETARY,
   *                                                                    ZERO_AMOUNT,
   *                                                                    UNKNOWN_ACCOUNT
   *                                                                    or
   *                                                                    IDEMPOTENCY_KEY_REUSED
   */
  Result start(StartPaymentCommand command);
}
