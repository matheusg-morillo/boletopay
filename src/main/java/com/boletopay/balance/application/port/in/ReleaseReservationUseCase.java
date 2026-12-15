package com.boletopay.balance.application.port.in;

import com.boletopay.shared.messaging.SagaMessage;

public interface ReleaseReservationUseCase {

    void release(SagaMessage.ReleaseReservation cmd);
}
