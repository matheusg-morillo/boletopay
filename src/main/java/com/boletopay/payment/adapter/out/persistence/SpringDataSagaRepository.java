package com.boletopay.payment.adapter.out.persistence;

import com.boletopay.payment.domain.saga.SagaState;
import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

interface SpringDataSagaRepository extends JpaRepository<SagaEntity, UUID> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT s FROM SagaEntity s WHERE s.id = :id")
    Optional<SagaEntity> lockById(@Param("id") UUID id);

    @Query("""
            SELECT s.id FROM SagaEntity s
            WHERE s.state = :state AND s.nextAttemptAt <= :now
            ORDER BY s.nextAttemptAt""")
    List<UUID> findIdsDue(@Param("state") SagaState state, @Param("now") Instant now, Limit limit);

    // Native on purpose: JPQL has no SKIP LOCKED, and UPDATE ... RETURNING claims and reads in one statement.
    // Read-write transaction: Spring Data would otherwise run a query method in a read-only one.
    @Transactional
    @Query(nativeQuery = true, value = """
            UPDATE saga SET next_attempt_at = :leaseUntil
            WHERE id IN (
              SELECT id FROM saga
              WHERE state = 'SETTLEMENT_UNKNOWN' AND next_attempt_at <= :now
              ORDER BY next_attempt_at
              LIMIT :limit
              FOR UPDATE SKIP LOCKED)
            RETURNING *""")
    List<SagaEntity> claimDue(@Param("now") Instant now, @Param("leaseUntil") Instant leaseUntil,
                              @Param("limit") int limit);
}
