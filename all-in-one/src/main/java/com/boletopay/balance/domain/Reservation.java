package com.boletopay.balance.domain;

import java.util.UUID;

public record Reservation(UUID id, UUID sagaId, String accountId, long amountCents, ReservationStatus status) {
}
