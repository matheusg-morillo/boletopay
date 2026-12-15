package com.boletopay.balance.infrastructure.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(name = "account")
class AccountEntity {

    @Id
    private String id;

    @Column(name = "balance_cents", nullable = false)
    private long balanceCents;

    protected AccountEntity() {}
}
