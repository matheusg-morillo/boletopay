package com.boletopay.payment.adapter.out.persistence;

import com.boletopay.payment.application.port.out.SagaRepository.TransitionRecord;
import com.boletopay.payment.domain.saga.SagaState;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "saga_transition")
class SagaTransitionEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "saga_id", nullable = false)
    private UUID sagaId;

    @Enumerated(EnumType.STRING)
    @Column(name = "from_state")
    private SagaState fromState;

    @Enumerated(EnumType.STRING)
    @Column(name = "to_state", nullable = false)
    private SagaState toState;

    @Column(nullable = false)
    private String trigger;

    @Column(nullable = false)
    private Instant at;

    protected SagaTransitionEntity() {}

    SagaTransitionEntity(UUID sagaId, SagaState fromState, SagaState toState, String trigger, Instant at) {
        this.sagaId = sagaId;
        this.fromState = fromState;
        this.toState = toState;
        this.trigger = trigger;
        this.at = at;
    }

    TransitionRecord toDomain() {
        return new TransitionRecord(fromState, toState, trigger, at);
    }
}
