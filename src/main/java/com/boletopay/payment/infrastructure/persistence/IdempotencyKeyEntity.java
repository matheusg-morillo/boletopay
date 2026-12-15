package com.boletopay.payment.infrastructure.persistence;

import com.boletopay.payment.domain.saga.IdempotencyRepository.IdempotencyRecord;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "idempotency_key")
class IdempotencyKeyEntity {

    @Id
    private String key;

    @Column(name = "request_hash", nullable = false)
    private String requestHash;

    @Column(name = "saga_id", nullable = false)
    private UUID sagaId;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected IdempotencyKeyEntity() {}

    IdempotencyRecord toDomain() {
        return new IdempotencyRecord(key, requestHash, sagaId);
    }
}
