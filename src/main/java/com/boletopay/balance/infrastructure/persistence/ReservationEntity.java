package com.boletopay.balance.infrastructure.persistence;

import com.boletopay.balance.domain.Reservation;
import com.boletopay.balance.domain.ReservationStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "reservation")
class ReservationEntity {

    @Id
    private UUID id;

    @Column(name = "saga_id", nullable = false, unique = true)
    private UUID sagaId;

    @Column(name = "account_id", nullable = false)
    private String accountId;

    @Column(name = "amount_cents", nullable = false)
    private long amountCents;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ReservationStatus status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected ReservationEntity() {}

    ReservationEntity(UUID id, UUID sagaId, String accountId, long amountCents, ReservationStatus status, Instant now) {
        this.id = id;
        this.sagaId = sagaId;
        this.accountId = accountId;
        this.amountCents = amountCents;
        this.status = status;
        this.createdAt = now;
        this.updatedAt = now;
    }

    Reservation toDomain() {
        return new Reservation(id, sagaId, accountId, amountCents, status);
    }
}
