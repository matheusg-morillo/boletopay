package com.boletopay.balance.adapter.out.persistence;

import com.boletopay.balance.domain.Reservation;
import com.boletopay.balance.application.port.out.ReservationRepository;
import com.boletopay.balance.domain.ReservationStatus;
import jakarta.persistence.EntityManager;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class JpaReservationRepository implements ReservationRepository {

    private final SpringDataReservationRepository reservations;
    private final EntityManager em;

    JpaReservationRepository(SpringDataReservationRepository reservations, EntityManager em) {
        this.reservations = reservations;
        this.em = em;
    }

    @Override
    @Transactional
    public void insertHeld(UUID sagaId, String accountId, long amountCents, Instant now) {
        insert(sagaId, accountId, amountCents, ReservationStatus.HELD, now);
    }

    @Override
    @Transactional
    public void insertDeclined(UUID sagaId, String accountId, long amountCents, Instant now) {
        insert(sagaId, accountId, amountCents, ReservationStatus.DECLINED, now);
    }

    // persist, not save: the id is assigned here, and save would merge (an extra SELECT) instead of inserting.
    private void insert(UUID sagaId, String accountId, long amountCents, ReservationStatus status, Instant now) {
        em.persist(new ReservationEntity(UUID.randomUUID(), sagaId, accountId, amountCents, status, now));
    }

    @Override
    public boolean capture(UUID sagaId, Instant now) {
        return reservations.transitionFromHeld(sagaId, ReservationStatus.CAPTURED, now) == 1;
    }

    @Override
    public boolean release(UUID sagaId, Instant now) {
        return reservations.transitionFromHeld(sagaId, ReservationStatus.RELEASED, now) == 1;
    }

    @Override
    public Optional<Reservation> findBySagaId(UUID sagaId) {
        return reservations.findBySagaId(sagaId).map(ReservationEntity::toDomain);
    }
}
