package com.boletopay.payment.application.port.in;

import com.boletopay.shared.messaging.SagaMessage;

/** Inbound port for saga events arriving from other contexts. */
public interface SagaOrchestratorUseCase {

  void handle(SagaMessage.Event event);
}
