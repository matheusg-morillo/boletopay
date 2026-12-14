package com.boletopay.participant;

import com.boletopay.boleto.BoletoParser;
import com.boletopay.boleto.InvalidBoletoException;
import com.boletopay.messaging.SagaMessage;
import com.boletopay.outbox.OutboxWriter;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ValidationParticipant {

    private final BoletoParser parser;
    private final OutboxWriter outbox;

    public ValidationParticipant(BoletoParser parser, OutboxWriter outbox) {
        this.parser = parser;
        this.outbox = outbox;
    }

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
