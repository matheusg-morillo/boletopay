package com.boletopay.payment.application.port.in;

public interface ReconcileSettlementsUseCase {

  /**
   * Claims sagas waiting on settlement and follows each one up (timeout or query,
   * through the outbox).
   * Makes no calls to settlement. Returns the number of sagas claimed.
   */
  int runOnce();
}
