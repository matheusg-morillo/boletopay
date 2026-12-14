package com.boletopay.settlement.mock;

import java.time.Clock;
import java.time.OffsetDateTime;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Per-key linearizable store: settle and cancel both INSERT ... ON CONFLICT DO NOTHING and then read the row,
 * so whichever commits first wins. Each operation is its own transaction; sleeping is the caller's job.
 */
@Component
public class MockSettlementStore {

    /** status null means "answer 503"; hang means "sleep after commit, before answering". */
    public record SettleOutcome(String status, boolean hang) {}

    private final JdbcTemplate jdbc;
    private final Clock clock;

    public MockSettlementStore(JdbcTemplate jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    @Transactional
    public SettleOutcome settle(String key, long amountCents) {
        int magic = (int) (amountCents % 100);
        // Short-circuit only: an existing row always wins. The decisive write is still INSERT ... ON CONFLICT.
        String existing = findStatus(key);
        if (existing != null && !"IN_FLIGHT".equals(existing)) {
            return new SettleOutcome("SETTLED".equals(existing) ? "SETTLED" : "REJECTED", magic == 77);
        }
        return switch (magic) {
            case 66 -> new SettleOutcome(insertAndRead(key, "REJECTED", amountCents), false);
            case 77 -> new SettleOutcome(insertAndRead(key, "SETTLED", amountCents), true);
            case 88 -> isQueried(key)
                    ? settledNormally(key, amountCents)
                    : new SettleOutcome(null, true);
            case 99 -> incrementSettleCalls(key) <= 2
                    ? new SettleOutcome(null, false)
                    : settledNormally(key, amountCents);
            default -> settledNormally(key, amountCents);
        };
    }

    @Transactional
    public String query(String key) {
        jdbc.update("""
                INSERT INTO mock_settlement_probe (settlement_key, queried) VALUES (?, true)
                ON CONFLICT (settlement_key) DO UPDATE SET queried = true""", key);
        return jdbc.query("SELECT status FROM mock_settlement WHERE settlement_key = ?",
                        (rs, i) -> rs.getString(1), key).stream().findFirst()
                .map(s -> s.equals("CANCELLED") ? "REJECTED" : s)
                .orElse("NEVER_SEEN");
    }

    @Transactional
    public String cancel(String key) {
        return switch (insertAndRead(key, "CANCELLED", null)) {
            case "CANCELLED" -> "CANCELLED";
            case "SETTLED" -> "ALREADY_SETTLED";
            case "REJECTED" -> "ALREADY_REJECTED";
            default -> "IN_FLIGHT";
        };
    }

    private SettleOutcome settledNormally(String key, long amountCents) {
        return new SettleOutcome(insertAndRead(key, "SETTLED", amountCents), false);
    }

    private String insertAndRead(String key, String status, Long amountCents) {
        jdbc.update("""
                INSERT INTO mock_settlement (settlement_key, status, amount_cents, updated_at) VALUES (?, ?, ?, ?)
                ON CONFLICT (settlement_key) DO NOTHING""", key, status, amountCents, OffsetDateTime.now(clock));
        String stored = jdbc.queryForObject("SELECT status FROM mock_settlement WHERE settlement_key = ?",
                String.class, key);
        return stored.equals("CANCELLED") && !status.equals("CANCELLED") ? "REJECTED" : stored;
    }

    private String findStatus(String key) {
        return jdbc.query("SELECT status FROM mock_settlement WHERE settlement_key = ?",
                (rs, i) -> rs.getString(1), key).stream().findFirst().orElse(null);
    }

    private boolean isQueried(String key) {
        return Boolean.TRUE.equals(jdbc.query("SELECT queried FROM mock_settlement_probe WHERE settlement_key = ?",
                (rs, i) -> rs.getBoolean(1), key).stream().findFirst().orElse(false));
    }

    private int incrementSettleCalls(String key) {
        return jdbc.queryForObject("""
                INSERT INTO mock_settlement_probe (settlement_key, settle_calls) VALUES (?, 1)
                ON CONFLICT (settlement_key) DO UPDATE SET settle_calls = mock_settlement_probe.settle_calls + 1
                RETURNING settle_calls""", Integer.class, key);
    }
}
