package com.boletopay.payment.application.port.out;

import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.TransitionRecord;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface SagaRepository {

    void insert(Saga s);

    Optional<Saga> findById(UUID id);

    /** Locks the row until the surrounding transaction ends. */
    Optional<Saga> lockById(UUID id);

    void update(Saga s);

    /**
     * Claims RESERVED_BALANCE, SETTLEMENT_SENT and SETTLEMENT_UNKNOWN sagas whose next attempt is due by leasing
     * them; one statement, so it is its own transaction.
     */
    List<Saga> claimDue(Instant now, Duration lease, int limit);

    void recordTransition(UUID sagaId, SagaState from, SagaState to, String trigger, Instant at);

    List<TransitionRecord> history(UUID sagaId);
}
