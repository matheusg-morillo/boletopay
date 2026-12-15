package com.boletopay.payment.infrastructure.persistence;

import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaState;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "saga")
class SagaEntity {

    @Id
    private UUID id;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SagaState state;

    private String reason;

    @Column(name = "last_trigger")
    private String lastTrigger;

    @Column(nullable = false, updatable = false)
    private String barcode;

    @Column(name = "amount_cents", nullable = false, updatable = false)
    private long amountCents;

    @Column(name = "payer_account_id", nullable = false, updatable = false)
    private String payerAccountId;

    @Column(name = "settlement_key", unique = true)
    private String settlementKey;

    @Column(nullable = false)
    private int attempts;

    @Column(name = "resend_count", nullable = false)
    private int resendCount;

    @Column(name = "next_attempt_at")
    private Instant nextAttemptAt;

    @Column(name = "deadline_at", nullable = false)
    private Instant deadlineAt;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected SagaEntity() {}

    static SagaEntity from(Saga s) {
        SagaEntity e = new SagaEntity();
        e.id = s.id();
        e.barcode = s.barcode();
        e.amountCents = s.amountCents();
        e.payerAccountId = s.payerAccountId();
        e.createdAt = s.createdAt();
        e.apply(s);
        return e;
    }

    /** Copies the mutable fields; identity and payment data are fixed at insert. */
    void apply(Saga s) {
        state = s.state();
        reason = s.reason();
        lastTrigger = s.lastTrigger();
        settlementKey = s.settlementKey();
        attempts = s.attempts();
        resendCount = s.resendCount();
        nextAttemptAt = s.nextAttemptAt();
        deadlineAt = s.deadlineAt();
        updatedAt = s.updatedAt();
    }

    Saga toDomain() {
        return new Saga(id, state, reason, lastTrigger, barcode, amountCents, payerAccountId, settlementKey,
                attempts, resendCount, nextAttemptAt, deadlineAt, createdAt, updatedAt);
    }
}
