package com.boletopay.shared.infrastructure.kafka;

import com.boletopay.shared.messaging.SagaMessage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

@Component
public class MessageCodec {
    private final ObjectMapper mapper;

    public MessageCodec(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public String encode(SagaMessage m) {
        try {
            return mapper.writeValueAsString(m);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Cannot encode " + m.getClass().getSimpleName(), e);
        }
    }

    public SagaMessage decode(String json) {
        try {
            return mapper.readValue(json, SagaMessage.class);
        } catch (JsonProcessingException e) {
            throw new UndecodableMessageException("Cannot decode message", e);
        }
    }
}
