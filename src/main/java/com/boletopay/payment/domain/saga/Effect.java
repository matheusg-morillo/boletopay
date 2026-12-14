package com.boletopay.payment.domain.saga;

public enum Effect {
    VALIDATE_BARCODE,
    RESERVE_BALANCE,
    SETTLE_PAYMENT,
    CAPTURE_RESERVATION,
    RELEASE_RESERVATION
}
