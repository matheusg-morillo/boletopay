package com.boletopay.settlement.application.port.in;

/** The settlement system could not answer (timeout or 5xx): the outcome of the call is unknown. */
public class SettlementQueryUnavailableException extends RuntimeException {
    public SettlementQueryUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
