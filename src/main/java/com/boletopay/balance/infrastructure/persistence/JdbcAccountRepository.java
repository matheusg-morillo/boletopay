package com.boletopay.balance.infrastructure.persistence;

import com.boletopay.balance.domain.AccountRepository;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class JdbcAccountRepository implements AccountRepository {
    private final JdbcTemplate jdbc;

    public JdbcAccountRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public boolean debitIfSufficient(String accountId, long cents) {
        return jdbc.update("UPDATE account SET balance_cents = balance_cents - ? WHERE id = ? AND balance_cents >= ?",
                cents, accountId, cents) == 1;
    }

    @Override
    public void credit(String accountId, long cents) {
        jdbc.update("UPDATE account SET balance_cents = balance_cents + ? WHERE id = ?", cents, accountId);
    }

    @Override
    public boolean exists(String accountId) {
        return Boolean.TRUE.equals(
                jdbc.queryForObject("SELECT EXISTS (SELECT 1 FROM account WHERE id = ?)", Boolean.class, accountId));
    }
}
