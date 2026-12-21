package com.boletopay.mockprovider;

import java.time.Clock;
import java.time.OffsetDateTime;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Per-key linearizable store: settle and cancel both INSERT ... ON CONFLICT DO
 * NOTHING and then read the row,
 * so whichever commits first wins. A settle is only accepted (IN_FLIGHT plus
 * the outcome it will resolve to);
 * query and cancel first resolve a row whose resolve-after delay has passed.
 * Each operation is its own
 * transaction; sleeping is the caller's job.
 */
@Component
public class MockSettlementStore {

  /** hang means "sleep after commit, before answering". */
  public record SettleOutcome(boolean hang) {
  }

  private final JdbcTemplate jdbc;
  private final Clock clock;
  private final MockSettlementProperties props;
  private volatile MockSettlementMode mode = MockSettlementMode.SETTLE;

  public MockSettlementStore(JdbcTemplate jdbc, Clock clock, MockSettlementProperties props) {
    this.jdbc = jdbc;
    this.clock = clock;
    this.props = props;
  }

  public MockSettlementMode mode() {
    return mode;
  }

  public void mode(MockSettlementMode mode) {
    this.mode = mode;
  }

  @Transactional
  public SettleOutcome settle(String key, long amountCents) {
    MockSettlementMode current = mode;
    boolean hang = current == MockSettlementMode.LOSE_RESPONSE || current == MockSettlementMode.NO_RESPONSE;
    // Short-circuit only: a known key is accepted as is. The decisive write is
    // still INSERT ... ON CONFLICT.
    if (findStatus(key) == null) {
      accept(key, current == MockSettlementMode.REJECT ? "REJECTED" : "SETTLED", amountCents);
    }
    return new SettleOutcome(hang);
  }

  @Transactional
  public String query(String key) {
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

  private void accept(String key, String outcome, long amountCents) {
    OffsetDateTime now = OffsetDateTime.now(clock);
    jdbc.update("""
        INSERT INTO mock_settlement (settlement_key, status, outcome, accepted_at, amount_cents, updated_at)
        VALUES (?, 'IN_FLIGHT', ?, ?, ?, ?)
        ON CONFLICT (settlement_key) DO NOTHING""", key, outcome, now, amountCents, now);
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
}
