package com.boletopay.mockprovider;

import java.time.Clock;
import java.time.OffsetDateTime;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Per-key linearizable store: settle and cancel both INSERT ... ON CONFLICT DO NOTHING and then read the row,
 * so whichever commits first wins. A settle is only accepted (IN_FLIGHT plus the outcome it will resolve to);
 * query and cancel first resolve a row whose resolve-after delay has passed. Each operation is its own
 * transaction; sleeping is the caller's job.
 */
@Component
public class MockSettlementStore {

    /** accepted false means "answer 503"; hang means "sleep after commit, before answering". */
    public record SettleOutcome(boolean accepted, boolean hang) {}

    private final JdbcTemplate jdbc;
    private final Clock clock;
    private final MockSettlementProperties props;

    public MockSettlementStore(JdbcTemplate jdbc, Clock clock, MockSettlementProperties props) {
        this.jdbc = jdbc;
        this.clock = clock;
        this.props = props;
    }

    @Transactional
    public SettleOutcome settle(String key, long amountCents) {
        int magic = (int) (amountCents % 100);
        // Short-circuit only: a known key is accepted as is. The decisive write is still INSERT ... ON CONFLICT.
        if (findStatus(key) != null) {
            return new SettleOutcome(true, magic == 77);
        }
        return switch (magic) {
            case 66 -> accept(key, "REJECTED", amountCents, false);
            case 77 -> accept(key, "SETTLED", amountCents, true);
            case 88 -> isQueried(key)
                    ? accept(key, "SETTLED", amountCents, false)
                    : new SettleOutcome(false, false);
            case 99 -> incrementSettleCalls(key) <= 2
                    ? new SettleOutcome(false, false)
                    : accept(key, "SETTLED", amountCents, false);
            default -> accept(key, "SETTLED", amountCents, false);
        };
    }

    @Transactional
    public String query(String key) {
        jdbc.update("""
                INSERT INTO mock_settlement_probe (settlement_key, queried) VALUES (?, true)
                ON CONFLICT (settlement_key) DO UPDATE SET queried = true""", key);
        resolveIfDue(key);
        return jdbc.query("SELECT status FROM mock_settlement WHERE settlement_key = ?",
                        (rs, i) -> rs.getString(1), key).stream().findFirst()
                .map(s -> s.equals("CANCELLED") ? "REJECTED" : s)
                .orElse("NEVER_SEEN");
    }

    @Transactional
    public String cancel(String key) {
        resolveIfDue(key);
        return switch (insertAndRead(key, "CANCELLED", null)) {
            case "CANCELLED" -> "CANCELLED";
            case "SETTLED" -> "ALREADY_SETTLED";
            case "REJECTED" -> "ALREADY_REJECTED";
            default -> "IN_FLIGHT";
        };
    }

    private SettleOutcome accept(String key, String outcome, long amountCents, boolean hang) {
        OffsetDateTime now = OffsetDateTime.now(clock);
        jdbc.update("""
                INSERT INTO mock_settlement (settlement_key, status, outcome, accepted_at, amount_cents, updated_at)
                VALUES (?, 'IN_FLIGHT', ?, ?, ?, ?)
                ON CONFLICT (settlement_key) DO NOTHING""", key, outcome, now, amountCents, now);
        return new SettleOutcome(true, hang);
    }

    private void resolveIfDue(String key) {
        OffsetDateTime now = OffsetDateTime.now(clock);
        jdbc.update("""
                UPDATE mock_settlement SET status = outcome, updated_at = ?
                WHERE settlement_key = ? AND status = 'IN_FLIGHT' AND outcome IS NOT NULL AND accepted_at <= ?""",
                now, key, now.minus(props.resolveAfter()));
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
