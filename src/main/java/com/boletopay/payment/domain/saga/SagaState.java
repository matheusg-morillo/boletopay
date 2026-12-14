package com.boletopay.payment.domain.saga;

public enum SagaState {
    RECEIVED,
    VALIDATED,
    RESERVED_BALANCE,
    SETTLEMENT_SENT,
    DONE,
    REJECTED,
    SETTLEMENT_UNKNOWN;

    public boolean terminal() {
        return this == DONE || this == REJECTED;
    }
}
