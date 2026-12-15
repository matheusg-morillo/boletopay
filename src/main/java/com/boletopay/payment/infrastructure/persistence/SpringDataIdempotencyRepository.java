package com.boletopay.payment.infrastructure.persistence;

import java.time.Instant;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

interface SpringDataIdempotencyRepository extends JpaRepository<IdempotencyKeyEntity, String> {

    // Native on purpose: ON CONFLICT makes a concurrent inserter wait on the uncommitted row and then see the
    // conflict. A JPA persist would instead fail the whole transaction with a constraint violation.
    @Transactional
    @Modifying
    @Query(nativeQuery = true, value = """
            INSERT INTO idempotency_key (key, request_hash, saga_id, created_at)
            VALUES (:key, :requestHash, :sagaId, :createdAt)
            ON CONFLICT (key) DO NOTHING""")
    int insertIfAbsent(@Param("key") String key, @Param("requestHash") String requestHash,
                       @Param("sagaId") UUID sagaId, @Param("createdAt") Instant createdAt);
}
