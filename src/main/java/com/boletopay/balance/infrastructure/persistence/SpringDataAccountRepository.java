package com.boletopay.balance.infrastructure.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

interface SpringDataAccountRepository extends JpaRepository<AccountEntity, String> {

    // Guarded single-statement updates: the balance check and the write cannot race.
    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("UPDATE AccountEntity a SET a.balanceCents = a.balanceCents - :cents WHERE a.id = :id AND a.balanceCents >= :cents")
    int debitIfSufficient(@Param("id") String id, @Param("cents") long cents);

    @Transactional
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("UPDATE AccountEntity a SET a.balanceCents = a.balanceCents + :cents WHERE a.id = :id")
    int credit(@Param("id") String id, @Param("cents") long cents);
}
