package com.boletopay.participant;

import com.boletopay.shared.infrastructure.kafka.MessageCodec;
import com.boletopay.shared.messaging.SagaMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentCommandListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentCommandListener.class);

    private final MessageCodec codec;
    private final ValidationParticipant validation;

    public PaymentCommandListener(MessageCodec codec, ValidationParticipant validation) {
        this.codec = codec;
        this.validation = validation;
    }

    @KafkaListener(topics = "payment.commands", groupId = "payment-validation")
    public void onCommand(String payload) {
        SagaMessage message = codec.decode(payload);
        MDC.put("sagaId", String.valueOf(message.sagaId()));
        try {
            if (message instanceof SagaMessage.ValidateBarcode c) {
                validation.validate(c);
            } else {
                log.debug("Ignoring {} on commands topic", message.getClass().getSimpleName());
            }
        } finally {
            MDC.remove("sagaId");
        }
    }
}
