package com.boletopay.payment.domain.saga;

public enum SagaState {
    RECEIVED,
    VALIDATED,
    RESERVED_BALANCE,
    DONE,
    REJECTED,
    SETTLEMENT_UNKNOWN;

    public boolean terminal() {
        return this == DONE || this == REJECTED;
    }
}
