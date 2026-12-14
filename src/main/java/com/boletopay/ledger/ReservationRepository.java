package com.boletopay.ledger;

import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class ReservationRepository {

    public record Reservation(UUID id, UUID sagaId, String accountId, long amountCents, String status) {}

    private final JdbcTemplate jdbc;

    public ReservationRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<Reservation> findBySagaId(UUID sagaId) {
        return jdbc.query("SELECT id, saga_id, account_id, amount_cents, status FROM reservation WHERE saga_id = ?",
                (rs, i) -> new Reservation(rs.getObject("id", UUID.class), rs.getObject("saga_id", UUID.class),
                        rs.getString("account_id"), rs.getLong("amount_cents"), rs.getString("status")),
                sagaId).stream().findFirst();
    }
}
