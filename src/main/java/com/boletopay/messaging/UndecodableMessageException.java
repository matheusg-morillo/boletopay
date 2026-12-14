package com.boletopay.messaging;

/** Raised when a payload cannot be decoded into a {@link SagaMessage}; never worth retrying. */
public class UndecodableMessageException extends IllegalArgumentException {
    public UndecodableMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}
