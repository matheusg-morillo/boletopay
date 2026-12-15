package com.boletopay.payment.application.port.in;

public interface ReconcileSettlementsUseCase {

    /** Claims due sagas and resolves each one. Returns the number of sagas handled. */
    int runOnce();
}
