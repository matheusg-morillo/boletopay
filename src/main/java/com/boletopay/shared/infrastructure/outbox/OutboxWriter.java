package com.boletopay.shared.infrastructure.outbox;

import com.boletopay.shared.application.EventPublisher;
import com.boletopay.shared.infrastructure.kafka.MessageCodec;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.messaging.Topics;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Component
public class OutboxWriter implements EventPublisher {
    private final JdbcTemplate jdbc;
    private final MessageCodec codec;
    private final Clock clock;

    public OutboxWriter(JdbcTemplate jdbc, MessageCodec codec, Clock clock) {
        this.jdbc = jdbc;
        this.codec = codec;
        this.clock = clock;
    }

    /** Joins the caller's transaction; fails if there is none. */
    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(SagaMessage m) {
        OffsetDateTime now = OffsetDateTime.ofInstant(clock.instant(), ZoneOffset.UTC);
        jdbc.update(
                """
                INSERT INTO outbox (saga_id, topic, message_type, payload, status, attempts, next_attempt_at, created_at)
                VALUES (?, ?, ?, CAST(? AS jsonb), 'PENDING', 0, ?, ?)
                """,
                m.sagaId(),
                Topics.of(m),
                m.getClass().getSimpleName(),
                codec.encode(m),
                now,
                now);
    }

    @Override
    public boolean hasUnsent(UUID sagaId, String messageType) {
        return Boolean.TRUE.equals(jdbc.queryForObject(
                """
                SELECT EXISTS (SELECT 1 FROM outbox
                               WHERE saga_id = ? AND message_type = ? AND status IN ('PENDING', 'FAILED'))
                """,
                Boolean.class,
                sagaId,
                messageType));
    }
}
