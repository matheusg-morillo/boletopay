package com.boletopay.payment.application.port.in;

import com.boletopay.shared.messaging.SagaMessage;

public interface ValidateBarcodeUseCase {

    void validate(SagaMessage.ValidateBarcode cmd);
}
