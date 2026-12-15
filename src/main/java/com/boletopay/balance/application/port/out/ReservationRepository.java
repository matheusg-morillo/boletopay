package com.boletopay.balance.application.port.out;

import com.boletopay.balance.domain.Reservation;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface ReservationRepository {

    void insertHeld(UUID sagaId, String accountId, long amountCents, Instant now);

    /** Records a decline (no funds moved), so a duplicate ReserveBalance repeats the same answer. */
    void insertDeclined(UUID sagaId, String accountId, long amountCents, Instant now);

    /** HELD to CAPTURED. Returns true only when a row changed. */
    boolean capture(UUID sagaId, Instant now);

    /** HELD to RELEASED. Returns true only when a row changed. */
    boolean release(UUID sagaId, Instant now);

    Optional<Reservation> findBySagaId(UUID sagaId);
}
