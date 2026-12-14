package com.boletopay.ledger;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class ReservationRepository {

    public static final String DECLINED = "DECLINED";

    public record Reservation(UUID id, UUID sagaId, String accountId, long amountCents, String status) {}

    private final JdbcTemplate jdbc;

    public ReservationRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insertHeld(UUID sagaId, String accountId, long amountCents, Instant now) {
        insert(sagaId, accountId, amountCents, "HELD", now);
    }

    /** Records a decline (no funds moved), so a duplicate ReserveBalance repeats the same answer. */
    public void insertDeclined(UUID sagaId, String accountId, long amountCents, Instant now) {
        insert(sagaId, accountId, amountCents, "DECLINED", now);
    }

    private void insert(UUID sagaId, String accountId, long amountCents, String status, Instant now) {
        OffsetDateTime at = OffsetDateTime.ofInstant(now, ZoneOffset.UTC);
        jdbc.update("""
                INSERT INTO reservation (id, saga_id, account_id, amount_cents, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)""",
                UUID.randomUUID(), sagaId, accountId, amountCents, status, at, at);
    }

    /** HELD to CAPTURED. Returns true only when a row changed. */
    public boolean capture(UUID sagaId, Instant now) {
        return transition(sagaId, "CAPTURED", now);
    }

    /** HELD to RELEASED. Returns true only when a row changed. */
    public boolean release(UUID sagaId, Instant now) {
        return transition(sagaId, "RELEASED", now);
    }

    private boolean transition(UUID sagaId, String status, Instant now) {
        return jdbc.update("UPDATE reservation SET status = ?, updated_at = ? WHERE saga_id = ? AND status = 'HELD'",
                status, OffsetDateTime.ofInstant(now, ZoneOffset.UTC), sagaId) == 1;
    }

    public Optional<Reservation> findBySagaId(UUID sagaId) {
        return jdbc.query("SELECT id, saga_id, account_id, amount_cents, status FROM reservation WHERE saga_id = ?",
                (rs, i) -> new Reservation(rs.getObject("id", UUID.class), rs.getObject("saga_id", UUID.class),
                        rs.getString("account_id"), rs.getLong("amount_cents"), rs.getString("status")),
                sagaId).stream().findFirst();
    }
}
