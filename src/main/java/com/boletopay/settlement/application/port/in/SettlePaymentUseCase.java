package com.boletopay.settlement.application.port.in;

import com.boletopay.shared.messaging.SagaMessage;

public interface SettlePaymentUseCase {

    void settle(SagaMessage.SettlePayment cmd);
}
