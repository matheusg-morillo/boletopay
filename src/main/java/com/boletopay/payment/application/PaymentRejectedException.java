package com.boletopay.payment.application;

public class PaymentRejectedException extends RuntimeException {

    private final PaymentRejection reason;

    public PaymentRejectedException(PaymentRejection reason) {
        super(reason.name());
        this.reason = reason;
    }

    public PaymentRejection reason() {
        return reason;
    }
}
