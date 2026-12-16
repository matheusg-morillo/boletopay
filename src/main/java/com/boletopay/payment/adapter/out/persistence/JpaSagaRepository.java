package com.boletopay.payment.adapter.out.persistence;

import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.TransitionRecord;
import jakarta.persistence.EntityManager;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class JpaSagaRepository implements SagaRepository {

    private final SpringDataSagaRepository sagas;
    private final SpringDataSagaTransitionRepository transitions;
    private final EntityManager em;

    JpaSagaRepository(SpringDataSagaRepository sagas, SpringDataSagaTransitionRepository transitions, EntityManager em) {
        this.sagas = sagas;
        this.transitions = transitions;
        this.em = em;
    }

    @Override
    @Transactional
    public void insert(Saga s) {
        em.persist(SagaEntity.from(s));
        // saga_transition uses an IDENTITY key, so its INSERT runs at persist time. Flushing here puts the
        // saga row in first, ahead of the transition that references it.
        em.flush();
    }

    @Override
    public Optional<Saga> findById(UUID id) {
        return sagas.findById(id).map(SagaEntity::toDomain);
    }

    @Override
    public Optional<Saga> lockById(UUID id) {
        return sagas.lockById(id).map(SagaEntity::toDomain);
    }

    @Override
    @Transactional
    public void update(Saga s) {
        // Callers lock the row first, so this find is served from the persistence context.
        SagaEntity entity = em.find(SagaEntity.class, s.id());
        if (entity == null) {
            throw new IllegalStateException("saga " + s.id() + " not found");
        }
        entity.apply(s);
    }

    @Override
    public List<UUID> findTimedOut(Instant now, int limit) {
        return sagas.findIdsDue(SagaState.SETTLEMENT_SENT, now, Limit.of(limit));
    }

    @Override
    public List<Saga> claimDue(Instant now, Duration lease, int limit) {
        return sagas.claimDue(now, now.plus(lease), limit).stream()
                .map(SagaEntity::toDomain)
                .toList();
    }

    @Override
    @Transactional
    public void recordTransition(UUID sagaId, SagaState from, SagaState to, String trigger, Instant at) {
        em.persist(new SagaTransitionEntity(sagaId, from, to, trigger, at));
    }

    @Override
    public List<TransitionRecord> history(UUID sagaId) {
        return transitions.findBySagaIdOrderByIdAsc(sagaId).stream()
                .map(SagaTransitionEntity::toDomain)
                .toList();
    }
}
