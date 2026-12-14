package com.boletopay.saga;

import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class IdempotencyRepository {

    public record IdempotencyRecord(String key, String requestHash, UUID sagaId) {}

    private final JdbcTemplate jdbc;
    private final Clock clock;

    public IdempotencyRepository(JdbcTemplate jdbc, Clock clock) {
        this.jdbc = jdbc;
        this.clock = clock;
    }

    /** True when this call inserted the key. A concurrent inserter blocks on the uncommitted row, then reports the conflict. */
    public boolean insertIfAbsent(String key, String requestHash, UUID sagaId) {
        return jdbc.update("""
                INSERT INTO idempotency_key (key, request_hash, saga_id, created_at) VALUES (?, ?, ?, ?)
                ON CONFLICT (key) DO NOTHING""",
                key, requestHash, sagaId, OffsetDateTime.ofInstant(clock.instant(), ZoneOffset.UTC)) == 1;
    }

    public Optional<IdempotencyRecord> find(String key) {
        return jdbc.query("SELECT key, request_hash, saga_id FROM idempotency_key WHERE key = ?",
                (rs, i) -> new IdempotencyRecord(rs.getString("key"), rs.getString("request_hash"),
                        rs.getObject("saga_id", UUID.class)), key).stream().findFirst();
    }
}
