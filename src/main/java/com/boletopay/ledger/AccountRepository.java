package com.boletopay.ledger;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class AccountRepository {
    private final JdbcTemplate jdbc;

    public AccountRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Debits only when the balance covers the amount. Returns true when a row changed. */
    public boolean debitIfSufficient(String accountId, long cents) {
        return jdbc.update("UPDATE account SET balance_cents = balance_cents - ? WHERE id = ? AND balance_cents >= ?",
                cents, accountId, cents) == 1;
    }

    public void credit(String accountId, long cents) {
        jdbc.update("UPDATE account SET balance_cents = balance_cents + ? WHERE id = ?", cents, accountId);
    }

    public boolean exists(String accountId) {
        return Boolean.TRUE.equals(
                jdbc.queryForObject("SELECT EXISTS (SELECT 1 FROM account WHERE id = ?)", Boolean.class, accountId));
    }
}
