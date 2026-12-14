package com.boletopay.payment.infrastructure.persistence;

import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaRepository;
import com.boletopay.payment.domain.saga.SagaState;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class JdbcSagaRepository implements SagaRepository {

    private static final String COLUMNS = """
            id, state, reason, last_trigger, barcode, amount_cents, payer_account_id, settlement_key,
            attempts, resend_count, next_attempt_at, deadline_at, created_at, updated_at""";

    private static final RowMapper<Saga> MAPPER = (rs, i) -> new Saga(
            rs.getObject("id", UUID.class),
            SagaState.valueOf(rs.getString("state")),
            rs.getString("reason"),
            rs.getString("last_trigger"),
            rs.getString("barcode"),
            rs.getLong("amount_cents"),
            rs.getString("payer_account_id"),
            rs.getString("settlement_key"),
            rs.getInt("attempts"),
            rs.getInt("resend_count"),
            instant(rs, "next_attempt_at"),
            instant(rs, "deadline_at"),
            instant(rs, "created_at"),
            instant(rs, "updated_at"));

    private final JdbcTemplate jdbc;

    public JdbcSagaRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void insert(Saga s) {
        jdbc.update("INSERT INTO saga (" + COLUMNS + ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                s.id(), s.state().name(), s.reason(), s.lastTrigger(), s.barcode(), s.amountCents(),
                s.payerAccountId(), s.settlementKey(), s.attempts(), s.resendCount(), odt(s.nextAttemptAt()),
                odt(s.deadlineAt()), odt(s.createdAt()), odt(s.updatedAt()));
    }

    @Override
    public Optional<Saga> findById(UUID id) {
        return jdbc.query("SELECT " + COLUMNS + " FROM saga WHERE id = ?", MAPPER, id).stream().findFirst();
    }

    @Override
    public Optional<Saga> lockById(UUID id) {
        return jdbc.query("SELECT " + COLUMNS + " FROM saga WHERE id = ? FOR UPDATE", MAPPER, id).stream().findFirst();
    }

    @Override
    public void update(Saga s) {
        jdbc.update("""
                UPDATE saga SET state = ?, reason = ?, last_trigger = ?, settlement_key = ?, attempts = ?,
                    resend_count = ?, next_attempt_at = ?, deadline_at = ?, updated_at = ?
                WHERE id = ?""",
                s.state().name(), s.reason(), s.lastTrigger(), s.settlementKey(), s.attempts(), s.resendCount(),
                odt(s.nextAttemptAt()), odt(s.deadlineAt()), odt(s.updatedAt()), s.id());
    }

    @Override
    public List<Saga> claimDue(Instant now, Duration staleAfter, Duration lease, int limit) {
        return jdbc.query("""
                UPDATE saga SET next_attempt_at = ?
                WHERE id IN (
                  SELECT id FROM saga
                  WHERE (state = 'SETTLEMENT_UNKNOWN' AND next_attempt_at <= ?)
                     OR (state = 'SETTLEMENT_SENT' AND updated_at <= ?
                         AND (next_attempt_at IS NULL OR next_attempt_at <= ?))
                  ORDER BY next_attempt_at NULLS FIRST
                  LIMIT ?
                  FOR UPDATE SKIP LOCKED)
                RETURNING """ + " " + COLUMNS,
                MAPPER, odt(now.plus(lease)), odt(now), odt(now.minus(staleAfter)), odt(now), limit);
    }

    @Override
    public void recordTransition(UUID sagaId, SagaState from, SagaState to, String trigger, Instant at) {
        jdbc.update("INSERT INTO saga_transition (saga_id, from_state, to_state, trigger, at) VALUES (?,?,?,?,?)",
                sagaId, from == null ? null : from.name(), to.name(), trigger, odt(at));
    }

    @Override
    public List<TransitionRecord> history(UUID sagaId) {
        return jdbc.query("SELECT from_state, to_state, trigger, at FROM saga_transition WHERE saga_id = ? ORDER BY id",
                (rs, i) -> new TransitionRecord(
                        rs.getString("from_state") == null ? null : SagaState.valueOf(rs.getString("from_state")),
                        SagaState.valueOf(rs.getString("to_state")),
                        rs.getString("trigger"),
                        instant(rs, "at")),
                sagaId);
    }

    private static OffsetDateTime odt(Instant i) {
        return i == null ? null : OffsetDateTime.ofInstant(i, ZoneOffset.UTC);
    }

    private static Instant instant(ResultSet rs, String col) throws SQLException {
        OffsetDateTime o = rs.getObject(col, OffsetDateTime.class);
        return o == null ? null : o.toInstant();
    }
}
