package com.boletopay.shared.infrastructure.kafka;

import com.boletopay.shared.messaging.SagaMessage;

/** Raised when a payload cannot be decoded into a {@link SagaMessage}; never worth retrying. */
public class UndecodableMessageException extends IllegalArgumentException {
    public UndecodableMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}
