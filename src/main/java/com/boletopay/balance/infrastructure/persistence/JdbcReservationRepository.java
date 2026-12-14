package com.boletopay.balance.infrastructure.persistence;

import com.boletopay.balance.domain.Reservation;
import com.boletopay.balance.domain.ReservationRepository;
import com.boletopay.balance.domain.ReservationStatus;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class JdbcReservationRepository implements ReservationRepository {

    private final JdbcTemplate jdbc;

    public JdbcReservationRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public void insertHeld(UUID sagaId, String accountId, long amountCents, Instant now) {
        insert(sagaId, accountId, amountCents, ReservationStatus.HELD, now);
    }

    @Override
    public void insertDeclined(UUID sagaId, String accountId, long amountCents, Instant now) {
        insert(sagaId, accountId, amountCents, ReservationStatus.DECLINED, now);
    }

    private void insert(UUID sagaId, String accountId, long amountCents, ReservationStatus status, Instant now) {
        OffsetDateTime at = OffsetDateTime.ofInstant(now, ZoneOffset.UTC);
        jdbc.update("""
                INSERT INTO reservation (id, saga_id, account_id, amount_cents, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)""",
                UUID.randomUUID(), sagaId, accountId, amountCents, status.name(), at, at);
    }

    @Override
    public boolean capture(UUID sagaId, Instant now) {
        return transition(sagaId, ReservationStatus.CAPTURED, now);
    }

    @Override
    public boolean release(UUID sagaId, Instant now) {
        return transition(sagaId, ReservationStatus.RELEASED, now);
    }

    private boolean transition(UUID sagaId, ReservationStatus status, Instant now) {
        return jdbc.update("UPDATE reservation SET status = ?, updated_at = ? WHERE saga_id = ? AND status = 'HELD'",
                status.name(), OffsetDateTime.ofInstant(now, ZoneOffset.UTC), sagaId) == 1;
    }

    @Override
    public Optional<Reservation> findBySagaId(UUID sagaId) {
        return jdbc.query("SELECT id, saga_id, account_id, amount_cents, status FROM reservation WHERE saga_id = ?",
                (rs, i) -> new Reservation(rs.getObject("id", UUID.class), rs.getObject("saga_id", UUID.class),
                        rs.getString("account_id"), rs.getLong("amount_cents"),
                        ReservationStatus.valueOf(rs.getString("status"))),
                sagaId).stream().findFirst();
    }
}
