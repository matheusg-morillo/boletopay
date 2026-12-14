package com.boletopay.settlement.infrastructure;

import com.boletopay.settlement.application.SettlePayment;
import com.boletopay.shared.infrastructure.kafka.MessageCodec;
import com.boletopay.shared.messaging.SagaMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class SettlementCommandListener {

    private static final Logger log = LoggerFactory.getLogger(SettlementCommandListener.class);

    private final MessageCodec codec;
    private final SettlePayment settlement;

    public SettlementCommandListener(MessageCodec codec, SettlePayment settlement) {
        this.codec = codec;
        this.settlement = settlement;
    }

    @KafkaListener(topics = "settlement.commands", groupId = "settlement")
    public void onCommand(String payload) {
        SagaMessage message = codec.decode(payload);
        MDC.put("sagaId", String.valueOf(message.sagaId()));
        try {
            if (message instanceof SagaMessage.SettlePayment c) {
                settlement.settle(c);
            } else {
                log.info("Ignoring {} on settlement topic", message.getClass().getSimpleName());
            }
        } finally {
            MDC.remove("sagaId");
        }
    }
}
