package com.boletopay.settlement.adapter.in.messaging;

import com.boletopay.settlement.application.port.in.SettlePaymentUseCase;
import com.boletopay.settlement.application.port.in.SettlementFollowUpUseCase;
import com.boletopay.shared.adapter.kafka.MessageCodec;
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
    private final SettlePaymentUseCase settlement;
    private final SettlementFollowUpUseCase followUp;

    public SettlementCommandListener(MessageCodec codec, SettlePaymentUseCase settlement,
            SettlementFollowUpUseCase followUp) {
        this.codec = codec;
        this.settlement = settlement;
        this.followUp = followUp;
    }

    @KafkaListener(topics = "settlement.commands", groupId = "settlement")
    public void onCommand(String payload) {
        SagaMessage message = codec.decode(payload);
        MDC.put("sagaId", String.valueOf(message.sagaId()));
        try {
            switch (message) {
                case SagaMessage.SettlePayment c -> settlement.settle(c);
                case SagaMessage.QuerySettlement c -> followUp.query(c);
                case SagaMessage.CancelSettlement c -> followUp.cancel(c);
                default -> log.info("Ignoring {} on settlement topic", message.getClass().getSimpleName());
            }
        } finally {
            MDC.remove("sagaId");
        }
    }
}
