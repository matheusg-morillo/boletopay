package com.boletopay.balance.adapter.in.messaging;

import com.boletopay.balance.application.port.in.CaptureReservationUseCase;
import com.boletopay.balance.application.port.in.ReleaseReservationUseCase;
import com.boletopay.balance.application.port.in.ReserveBalanceUseCase;
import com.boletopay.shared.adapter.kafka.MessageCodec;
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
    private final ReserveBalanceUseCase reserve;
    private final CaptureReservationUseCase capture;
    private final ReleaseReservationUseCase release;

    public BalanceCommandListener(MessageCodec codec, ReserveBalanceUseCase reserve, CaptureReservationUseCase capture,
            ReleaseReservationUseCase release) {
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
