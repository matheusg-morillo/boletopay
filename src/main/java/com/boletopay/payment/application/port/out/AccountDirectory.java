package com.boletopay.payment.application.port.out;

/**
 * Whether a payer account exists. Owned by payment, answered by the balance
 * context.
 */
public interface AccountDirectory {

  boolean exists(String accountId);
}
