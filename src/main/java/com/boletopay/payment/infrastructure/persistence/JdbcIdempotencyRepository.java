package com.boletopay.payment.infrastructure.persistence;

import com.boletopay.payment.domain.saga.IdempotencyRepository;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class JdbcIdempotencyRepository implements IdempotencyRepository {

    private final JdbcTemplate jdbc;
    private final Clock clock;

    public JdbcIdempotencyRepository(JdbcTemplate jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    @Override
    public boolean insertIfAbsent(String key, String requestHash, UUID sagaId) {
        return jdbc.update("""
                INSERT INTO idempotency_key (key, request_hash, saga_id, created_at) VALUES (?, ?, ?, ?)
                ON CONFLICT (key) DO NOTHING""",
                key, requestHash, sagaId, OffsetDateTime.ofInstant(clock.instant(), ZoneOffset.UTC)) == 1;
    }

    @Override
    public Optional<IdempotencyRecord> find(String key) {
        return jdbc.query("SELECT key, request_hash, saga_id FROM idempotency_key WHERE key = ?",
                (rs, i) -> new IdempotencyRecord(rs.getString("key"), rs.getString("request_hash"),
                        rs.getObject("saga_id", UUID.class)), key).stream().findFirst();
    }
}
