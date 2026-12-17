package com.boletopay.payment.application.port.out;

import java.util.Optional;
import java.util.UUID;

/**
 * The reservation status a saga may show, empty when there is no visible
 * reservation.
 */
public interface ReservationStatusQuery {

  Optional<String> statusOf(UUID sagaId);
}
