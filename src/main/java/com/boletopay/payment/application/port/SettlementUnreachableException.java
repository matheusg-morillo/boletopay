package com.boletopay.payment.application.port;

public class SettlementUnreachableException extends RuntimeException {

    public SettlementUnreachableException(String message, Throwable cause) {
        super(message, cause);
    }
}
