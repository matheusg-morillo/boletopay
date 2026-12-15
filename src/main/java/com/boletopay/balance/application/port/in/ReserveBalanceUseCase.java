package com.boletopay.balance.application.port.in;

import com.boletopay.shared.messaging.SagaMessage;

public interface ReserveBalanceUseCase {

    void reserve(SagaMessage.ReserveBalance cmd);
}
