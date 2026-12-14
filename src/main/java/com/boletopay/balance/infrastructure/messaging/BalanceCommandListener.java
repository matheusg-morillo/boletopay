package com.boletopay.balance.infrastructure.messaging;

import com.boletopay.balance.application.CaptureReservation;
import com.boletopay.balance.application.ReleaseReservation;
import com.boletopay.balance.application.ReserveBalance;
import com.boletopay.shared.infrastructure.kafka.MessageCodec;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.messaging.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class BalanceCommandListener {

    private static final Logger log = LoggerFactory.getLogger(BalanceCommandListener.class);

    private final MessageCodec codec;
    private final ReserveBalance reserve;
    private final CaptureReservation capture;
    private final ReleaseReservation release;

    public BalanceCommandListener(MessageCodec codec, ReserveBalance reserve, CaptureReservation capture,
            ReleaseReservation release) {
        this.codec = codec;
        this.reserve = reserve;
        this.capture = capture;
        this.release = release;
    }

    @KafkaListener(topics = Topics.PAYMENT_COMMANDS, groupId = "balance")
    public void onCommand(String payload) {
        SagaMessage message = codec.decode(payload);
        MDC.put("sagaId", String.valueOf(message.sagaId()));
        try {
            switch (message) {
                case SagaMessage.ReserveBalance c -> reserve.reserve(c);
                case SagaMessage.CaptureReservation c -> capture.capture(c);
                case SagaMessage.ReleaseReservation c -> release.release(c);
                default -> log.debug("Ignoring {} on commands topic", message.getClass().getSimpleName());
            }
        } finally {
            MDC.remove("sagaId");
        }
    }
}
