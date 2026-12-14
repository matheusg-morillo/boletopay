package com.boletopay.saga;

import com.boletopay.messaging.MessageCodec;
import com.boletopay.messaging.SagaMessage;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentEventListener {

    private final MessageCodec codec;
    private final SagaOrchestrator orchestrator;

    public PaymentEventListener(MessageCodec codec, SagaOrchestrator orchestrator) {
        this.codec = codec;
        this.orchestrator = orchestrator;
    }

    @KafkaListener(topics = "payment.events", groupId = "orchestrator")
    public void onEvent(String payload) {
        SagaMessage message = codec.decode(payload);
        MDC.put("sagaId", String.valueOf(message.sagaId()));
        try {
            orchestrator.handle(message);
        } finally {
            MDC.remove("sagaId");
        }
    }
}
