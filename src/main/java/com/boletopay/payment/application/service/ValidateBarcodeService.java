package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.ValidateBarcodeUseCase;

import com.boletopay.payment.domain.boleto.BoletoParser;
import com.boletopay.payment.domain.boleto.InvalidBoletoException;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.application.port.out.EventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ValidateBarcodeService implements ValidateBarcodeUseCase {

    private final BoletoParser parser;
    private final EventPublisher outbox;

    public ValidateBarcodeService(BoletoParser parser, EventPublisher outbox) {
        this.parser = parser;
        this.outbox = outbox;
    }

    @Override
    @Transactional
    public void validate(SagaMessage.ValidateBarcode cmd) {
        try {
            parser.parse(cmd.barcode());
            outbox.append(new SagaMessage.BarcodeValidated(cmd.sagaId()));
        } catch (InvalidBoletoException e) {
            outbox.append(new SagaMessage.BarcodeInvalid(cmd.sagaId(), e.reason().name()));
        }
    }
}
