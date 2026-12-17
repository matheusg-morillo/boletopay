package com.boletopay.payment.adapter.in.messaging;

import com.boletopay.payment.application.port.in.ValidateBarcodeUseCase;
import com.boletopay.shared.adapter.kafka.MessageCodec;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.messaging.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ValidationCommandListener {

  private static final Logger log = LoggerFactory.getLogger(ValidationCommandListener.class);

  private final MessageCodec codec;
  private final ValidateBarcodeUseCase validation;

  public ValidationCommandListener(MessageCodec codec, ValidateBarcodeUseCase validation) {
    this.codec = codec;
    this.validation = validation;
  }

  @KafkaListener(topics = Topics.PAYMENT_COMMANDS, groupId = "payment-validation")
  public void onCommand(String payload) {
    SagaMessage message = codec.decode(payload);
    MDC.put("sagaId", String.valueOf(message.sagaId()));
    try {
      if (!(message instanceof SagaMessage.ValidationCommand command)) {
        log.debug("Ignoring {} on commands topic", message.getClass().getSimpleName());
        return;
      }
      switch (command) {
        case SagaMessage.ValidateBarcode c -> validation.validate(c);
      }
    } finally {
      MDC.remove("sagaId");
    }
  }
}
