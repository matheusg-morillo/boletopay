package com.boletopay.payment.domain.boleto;

public class InvalidBoletoException extends RuntimeException {

    private final BoletoReason reason;

    public InvalidBoletoException(BoletoReason reason) {
        super(reason.name());
        this.reason = reason;
    }

    public BoletoReason reason() {
        return reason;
    }
}
