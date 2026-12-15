package com.boletopay.balance.adapter.out.persistence;

import com.boletopay.balance.application.port.out.AccountRepository;
import org.springframework.stereotype.Repository;

@Repository
public class JpaAccountRepository implements AccountRepository {

    private final SpringDataAccountRepository accounts;

    JpaAccountRepository(SpringDataAccountRepository accounts) {
        this.accounts = accounts;
    }

    @Override
    public boolean debitIfSufficient(String accountId, long cents) {
        return accounts.debitIfSufficient(accountId, cents) == 1;
    }

    @Override
    public void credit(String accountId, long cents) {
        accounts.credit(accountId, cents);
    }

    @Override
    public boolean exists(String accountId) {
        return accounts.existsById(accountId);
    }
}
