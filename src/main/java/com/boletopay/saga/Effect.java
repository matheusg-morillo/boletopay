package com.boletopay.saga;

public enum Effect {
    VALIDATE_BARCODE,
    RESERVE_BALANCE,
    SETTLE_PAYMENT,
    CAPTURE_RESERVATION,
    RELEASE_RESERVATION
}
