package com.boletopay.balance.application.port.in;

import com.boletopay.shared.messaging.SagaMessage;

public interface CaptureReservationUseCase {

    void capture(SagaMessage.CaptureReservation cmd);
}
