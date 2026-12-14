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
    private final BalanceParticipant balance;

    public PaymentCommandListener(MessageCodec codec, ValidationParticipant validation, BalanceParticipant balance) {
        this.codec = codec;
        this.validation = validation;
        this.balance = balance;
    }

    @KafkaListener(topics = "payment.commands", groupId = "participants")
    public void onCommand(String payload) {
        SagaMessage message = codec.decode(payload);
        MDC.put("sagaId", String.valueOf(message.sagaId()));
        try {
            switch (message) {
                case SagaMessage.ValidateBarcode c -> validation.validate(c);
                case SagaMessage.ReserveBalance c -> balance.reserve(c);
                case SagaMessage.CaptureReservation c -> balance.capture(c);
                case SagaMessage.ReleaseReservation c -> balance.release(c);
                default -> log.info("Ignoring {} on commands topic", message.getClass().getSimpleName());
            }
        } finally {
            MDC.remove("sagaId");
        }
    }
}
