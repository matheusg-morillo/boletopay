package com.boletopay.payment.application.port.in;

/** Why the payment context refused a request. The web layer maps each one to an HTTP status and reason code. */
public enum PaymentRejection {
    IDEMPOTENCY_KEY_REUSED,
    AMOUNT_NOT_MONETARY,
    ZERO_AMOUNT,
    UNKNOWN_ACCOUNT,
    WORKFLOW_NOT_FOUND
}
