package com.boletopay.shared.adapter.out.outbox;

import com.boletopay.shared.config.OutboxProperties;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class OutboxDispatcher {
    private static final Logger log = LoggerFactory.getLogger(OutboxDispatcher.class);
    private static final long ADVISORY_LOCK_KEY = 4242;
    private static final Duration MAX_BACKOFF = Duration.ofSeconds(60);

    // Oldest unsent row per saga, only when that head row is PENDING and due.
    // A FAILED head row hides its saga's later rows; other sagas keep flowing.
    private static final String HEAD_ROWS =
            """
            SELECT head.id, head.saga_id, head.topic, head.message_type, head.payload::text AS payload, head.attempts
            FROM (
              SELECT DISTINCT ON (saga_id) *
              FROM outbox
              WHERE status IN ('PENDING', 'FAILED')
              ORDER BY saga_id, id
            ) head
            WHERE head.status = 'PENDING'
              AND head.next_attempt_at <= :now
            ORDER BY head.id
            LIMIT :limit
            """;

    private record Row(long id, String sagaId, String topic, String messageType, String payload, int attempts) {}

    private final NamedParameterJdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final OutboxProperties props;
    private final AtomicBoolean paused = new AtomicBoolean(false);
    // Held by the scheduled path for a whole cycle so pause() can wait for an in-flight one.
    private final ReentrantLock scheduledCycle = new ReentrantLock();

    public OutboxDispatcher(
            NamedParameterJdbcTemplate jdbc,
            KafkaTemplate<String, String> kafka,
            TransactionTemplate tx,
            Clock clock,
            OutboxProperties props) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.tx = tx;
        this.clock = clock;
        this.props = props;
    }

    /** Returns only after any scheduled cycle already in flight has finished. */
    public void pause() {
        paused.set(true);
        scheduledCycle.lock();
        scheduledCycle.unlock();
    }

    public void resume() {
        paused.set(false);
    }

    // Spring 6.1 does not parse "200ms" in fixedDelayString, so convert with Boot's DurationStyle.
    @Scheduled(
            fixedDelayString =
                    "#{T(org.springframework.boot.convert.DurationStyle).detectAndParse('${outbox.poll-interval:200ms}').toMillis()}")
    void poll() {
        scheduledCycle.lock();
        try {
            if (paused.get()) {
                return;
            }
            dispatchOnce();
        } catch (DataAccessException | IllegalStateException e) {
            log.warn("Outbox dispatch cycle failed: {}", e.toString());
        } finally {
            scheduledCycle.unlock();
        }
    }

    /**
     * One cycle in one transaction: lock, select heads, send all, wait for acks, update rows, commit.
     * Returns the number of rows published. (TransactionTemplate rather than @Transactional because the
     * scheduled wrapper calls this method on the same instance, which would bypass the proxy.)
     */
    public int dispatchOnce() {
        Integer published = tx.execute(status -> cycle());
        return published == null ? 0 : published;
    }

    private int cycle() {
        Boolean locked = jdbc.getJdbcOperations()
                .queryForObject("SELECT pg_try_advisory_xact_lock(?)", Boolean.class, ADVISORY_LOCK_KEY);
        if (!Boolean.TRUE.equals(locked)) {
            return 0;
        }
        Instant now = clock.instant();
        List<Row> rows = jdbc.query(
                HEAD_ROWS,
                new MapSqlParameterSource("now", utc(now)).addValue("limit", props.batchSize()),
                (rs, i) -> new Row(
                        rs.getLong("id"),
                        rs.getString("saga_id"),
                        rs.getString("topic"),
                        rs.getString("message_type"),
                        rs.getString("payload"),
                        rs.getInt("attempts")));
        if (rows.isEmpty()) {
            return 0;
        }

        List<CompletableFuture<?>> sends = new ArrayList<>(rows.size());
        for (Row row : rows) {
            sends.add(send(row));
        }

        long deadline = System.nanoTime() + props.sendTimeout().toNanos();
        int published = 0;
        for (int i = 0; i < rows.size(); i++) {
            Row row = rows.get(i);
            Throwable failure = await(sends.get(i), deadline);
            if (failure == null) {
                markPublished(row, now);
                published++;
            } else {
                markFailedAttempt(row, now, failure);
            }
        }
        return published;
    }

    private CompletableFuture<?> send(Row row) {
        try {
            ProducerRecord<String, String> record = new ProducerRecord<>(row.topic(), null, row.sagaId(), row.payload());
            record.headers().add("event-id", Long.toString(row.id()).getBytes(StandardCharsets.UTF_8));
            record.headers().add("message-type", row.messageType().getBytes(StandardCharsets.UTF_8));
            return kafka.send(record);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /** Returns null on broker ack, otherwise the failure (including timeout). */
    private Throwable await(CompletableFuture<?> future, long deadlineNanos) {
        try {
            future.get(Math.max(0, deadlineNanos - System.nanoTime()), TimeUnit.NANOSECONDS);
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (java.util.concurrent.TimeoutException e) {
            return e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return e;
        }
    }

    private void markPublished(Row row, Instant now) {
        jdbc.update(
                "UPDATE outbox SET status = 'PUBLISHED', published_at = :now WHERE id = :id",
                new MapSqlParameterSource("now", utc(now)).addValue("id", row.id()));
    }

    private void markFailedAttempt(Row row, Instant now, Throwable failure) {
        int attempts = row.attempts() + 1;
        boolean retriable = isRetriable(failure);
        boolean dead = !retriable && attempts >= props.maxAttempts();
        Instant next = now.plus(backoff(row.attempts()));
        if (dead) {
            log.error("Outbox row {} ({}) FAILED after {} attempts", row.id(), row.messageType(), attempts, failure);
        } else if (retriable && attempts >= props.maxAttempts()) {
            log.error("Outbox row {} ({}) still unpublished after {} attempts, retrying: {}",
                    row.id(), row.messageType(), attempts, failure.toString());
        } else {
            log.warn("Outbox row {} ({}) send failed (attempt {}): {}", row.id(), row.messageType(), attempts, failure.toString());
        }
        jdbc.update(
                "UPDATE outbox SET attempts = :attempts, next_attempt_at = :next, status = :status WHERE id = :id",
                new MapSqlParameterSource("attempts", attempts)
                        .addValue("next", utc(next))
                        .addValue("status", dead ? "FAILED" : "PENDING")
                        .addValue("id", row.id()));
    }

    /**
     * A failure that no retry can fix (the record cannot be serialised, is too large, or names an invalid topic).
     * Everything else, such as a broker outage or a timeout, is retriable and never makes a row FAILED.
     */
    static boolean isRetriable(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof SerializationException
                    || t instanceof RecordTooLargeException
                    || t instanceof RecordBatchTooLargeException
                    || t instanceof InvalidTopicException) {
                return false;
            }
        }
        return true;
    }

    /** min(1s * 2^attempts, 60s), where attempts is the count before this failure. */
    static Duration backoff(int attempts) {
        if (attempts >= 6) {
            return MAX_BACKOFF;
        }
        Duration d = Duration.ofSeconds(1L << attempts);
        return d.compareTo(MAX_BACKOFF) > 0 ? MAX_BACKOFF : d;
    }

    private static OffsetDateTime utc(Instant i) {
        return OffsetDateTime.ofInstant(i, ZoneOffset.UTC);
    }
}
