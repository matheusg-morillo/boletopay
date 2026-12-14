package com.boletopay.balance.domain;

public enum ReservationStatus {
    HELD,
    CAPTURED,
    RELEASED,
    /** Dedupe record for a refused reservation: no funds were ever held. */
    DECLINED
}
