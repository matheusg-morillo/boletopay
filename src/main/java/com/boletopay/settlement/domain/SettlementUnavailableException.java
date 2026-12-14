package com.boletopay.settlement.domain;

/** Connect/read timeout or 5xx from the settlement system: the outcome of the call is unknown. */
public class SettlementUnavailableException extends RuntimeException {
    public SettlementUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }

    public SettlementUnavailableException(String message) {
        super(message);
    }
}
