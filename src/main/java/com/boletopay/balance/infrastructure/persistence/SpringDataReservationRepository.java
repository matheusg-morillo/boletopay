package com.boletopay.balance.infrastructure.persistence;

import com.boletopay.balance.domain.ReservationStatus;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

interface SpringDataReservationRepository extends JpaRepository<ReservationEntity, UUID> {

    Optional<ReservationEntity> findBySagaId(UUID sagaId);

    /** Compare-and-set from HELD, so a duplicate capture or release changes nothing. */
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            UPDATE ReservationEntity r SET r.status = :to, r.updatedAt = :now
            WHERE r.sagaId = :sagaId AND r.status = com.boletopay.balance.domain.ReservationStatus.HELD""")
    int transitionFromHeld(@Param("sagaId") UUID sagaId, @Param("to") ReservationStatus to, @Param("now") Instant now);
}
