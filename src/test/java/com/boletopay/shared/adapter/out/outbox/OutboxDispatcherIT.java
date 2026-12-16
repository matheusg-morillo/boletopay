package com.boletopay.shared.adapter.out.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.boletopay.shared.adapter.kafka.MessageCodec;
import com.boletopay.shared.config.OutboxProperties;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.messaging.SagaMessage.BalanceReserved;
import com.boletopay.shared.messaging.SagaMessage.ReleaseReservation;
import com.boletopay.shared.messaging.SagaMessage.ReserveBalance;
import com.boletopay.shared.messaging.SagaMessage.SettlePayment;
import com.boletopay.shared.messaging.Topics;
import com.boletopay.support.IntegrationTest;
import com.github.dockerjava.api.DockerClient;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.DockerClientFactory;

class OutboxDispatcherIT extends IntegrationTest {
    @Autowired OutboxWriter writer;
    @Autowired OutboxDispatcher dispatcher;
    @Autowired OutboxProperties props;
    @Autowired MessageCodec codec;
    @Autowired JdbcTemplate jdbc;
    @Autowired TransactionTemplate tx;
    @Autowired DataSource dataSource;
    @Autowired NamedParameterJdbcTemplate namedJdbc;
    @Autowired KafkaTemplate<String, String> kafka;

    private final UUID sagaId = UUID.randomUUID();

    @BeforeEach
    void pause() {
        poller.pause();
    }

    @AfterEach
    void resume() {
        poller.resume();
    }

    @Test
    void appendOutsideTransactionFails() {
        assertThatThrownBy(() -> writer.append(new BalanceReserved(sagaId)))
                .isInstanceOf(IllegalTransactionStateException.class);
    }

    @Test
    void rolledBackTransactionPublishesNothing() {
        assertThatThrownBy(() -> tx.executeWithoutResult(s -> {
                    writer.append(new BalanceReserved(sagaId));
                    throw new IllegalStateException("boom");
                }))
                .isInstanceOf(IllegalStateException.class);

        dispatcher.dispatchOnce();

        assertThat(count(sagaId)).isZero();
        assertThat(consume(Topics.PAYMENT_EVENTS, sagaId, 0, Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void publishesCommittedRowKeyedBySagaWithEventIdHeader() {
        append(new BalanceReserved(sagaId));
        long rowId = ids(sagaId).get(0);

        dispatcher.dispatchOnce();

        List<ConsumerRecord<String, String>> records = consume(Topics.PAYMENT_EVENTS, sagaId, 1, Duration.ofSeconds(10));
        assertThat(records).hasSize(1);
        ConsumerRecord<String, String> r = records.get(0);
        assertThat(r.key()).isEqualTo(sagaId.toString());
        assertThat(new String(r.headers().lastHeader("event-id").value())).isEqualTo(Long.toString(rowId));
        assertThat(new String(r.headers().lastHeader("message-type").value())).isEqualTo("BalanceReserved");
        assertThat(codec.decode(r.value())).isEqualTo(new BalanceReserved(sagaId));
        assertThat(status(rowId)).isEqualTo("PUBLISHED");
        assertThat(publishedAt(rowId)).isEqualTo(clock.instant().atOffset(java.time.ZoneOffset.UTC));
    }

    @Test
    void rowsOfOneSagaArePublishedInOrder() {
        SagaMessage a = new ReserveBalance(sagaId, "ACC-001", 1);
        SagaMessage b = new ReserveBalance(sagaId, "ACC-001", 2);
        SagaMessage c = new ReserveBalance(sagaId, "ACC-001", 3);
        tx.executeWithoutResult(s -> {
            writer.append(a);
            writer.append(b);
            writer.append(c);
        });

        drain(sagaId);

        List<ConsumerRecord<String, String>> records = consume(Topics.PAYMENT_COMMANDS, sagaId, 3, Duration.ofSeconds(10));
        assertThat(records).extracting(r -> codec.decode(r.value())).containsExactly(a, b, c);
    }

    @Test
    void hasUnsentTracksPendingAndFailed() {
        assertThat(writer.hasUnsent(sagaId, "SettlePayment")).isFalse();
        append(new SettlePayment(sagaId, "stl-1", 5));
        assertThat(writer.hasUnsent(sagaId, "SettlePayment")).isTrue();
        assertThat(writer.hasUnsent(sagaId, "ReleaseReservation")).isFalse();
        drain(sagaId);
        assertThat(writer.hasUnsent(sagaId, "SettlePayment")).isFalse();
    }

    @Test
    void brokerOutageThenRecoveryLosesNothing() {
        DockerClient docker = DockerClientFactory.instance().client();
        SagaMessage first = new ReserveBalance(sagaId, "ACC-001", 1);
        SagaMessage second = new ReleaseReservation(sagaId);
        UUID otherSaga = UUID.randomUUID();
        SagaMessage third = new ReleaseReservation(otherSaga);

        docker.pauseContainerCmd(kafka().getContainerId()).exec();
        try {
            tx.executeWithoutResult(s -> {
                writer.append(first);
                writer.append(second);
                writer.append(third);
            });

            // only head row of sagaId and the row of otherSaga are attempted; this call may also see rows of other sagas
            dispatcher.dispatchOnce();

            assertThat(attempts(sagaId, 0)).isEqualTo(1);
            assertThat(status(ids(sagaId).get(0))).isEqualTo("PENDING");
            assertThat(nextAttemptAt(ids(sagaId).get(0)).toInstant()).isAfter(clock.instant());
            assertThat(attempts(sagaId, 1)).isZero();
        } finally {
            docker.unpauseContainerCmd(kafka().getContainerId()).exec();
        }

        drain(sagaId);
        drain(otherSaga);

        // At-least-once: a send that timed out on our side may still reach the broker, so the same event-id
        // can appear twice (consumers dedupe by event-id). Assert on distinct event-ids, in order.
        assertThat(distinctByEventId(consume(Topics.PAYMENT_COMMANDS, sagaId, 2)))
                .extracting(r -> codec.decode(r.value()))
                .containsExactly(first, second);
        assertThat(distinctByEventId(consume(Topics.PAYMENT_COMMANDS, otherSaga, 1)))
                .hasSize(1);
    }

    @Test
    void failedHeadRowBlocksOnlyItsOwnSaga() {
        UUID sagaB = UUID.randomUUID();
        insertRaw(sagaId, "bad topic!", "FAILED", 10);
        insertRaw(sagaId, Topics.PAYMENT_EVENTS, "PENDING", 0);
        append(new BalanceReserved(sagaB));

        drain(sagaB);

        assertThat(consume(Topics.PAYMENT_EVENTS, sagaB, 1, Duration.ofSeconds(10))).hasSize(1);
        assertThat(statuses(sagaId)).containsExactly("FAILED", "PENDING");
        dispatcher.dispatchOnce();
        assertThat(statuses(sagaId)).containsExactly("FAILED", "PENDING");
        assertThat(consume(Topics.PAYMENT_EVENTS, sagaId, 0, Duration.ofSeconds(1))).isEmpty();
    }

    @Test
    void rowBecomesFailedAfterMaxAttempts() {
        insertRaw(sagaId, "bad topic!", "PENDING", props.maxAttempts() - 2);

        dispatcher.dispatchOnce();
        assertThat(statuses(sagaId)).containsExactly("PENDING");
        assertThat(attempts(sagaId, 0)).isEqualTo(props.maxAttempts() - 1);

        clock.advance(Duration.ofMinutes(2));
        dispatcher.dispatchOnce();
        assertThat(statuses(sagaId)).containsExactly("FAILED");
        assertThat(attempts(sagaId, 0)).isEqualTo(props.maxAttempts());
    }

    @Test
    void retriableFailurePastMaxAttemptsStaysPending() {
        DockerClient docker = DockerClientFactory.instance().client();
        insertRaw(sagaId, Topics.PAYMENT_EVENTS, "PENDING", props.maxAttempts());

        docker.pauseContainerCmd(kafka().getContainerId()).exec();
        try {
            dispatcher.dispatchOnce();

            assertThat(statuses(sagaId)).containsExactly("PENDING");
            assertThat(attempts(sagaId, 0)).isEqualTo(props.maxAttempts() + 1);
            assertThat(nextAttemptAt(ids(sagaId).get(0)).toInstant()).isEqualTo(clock.instant().plusSeconds(60));
        } finally {
            docker.unpauseContainerCmd(kafka().getContainerId()).exec();
        }

        drain(sagaId);
        assertThat(consume(Topics.PAYMENT_EVENTS, sagaId, 1)).isNotEmpty();
    }

    @Test
    void skipsTheCycleWhileAnotherInstanceHoldsTheLock() throws Exception {
        append(new BalanceReserved(sagaId));
        long rowId = ids(sagaId).get(0);

        // Another instance mid-cycle, as Postgres sees it: a separate session holding the lock in an open transaction.
        try (Connection otherInstance = dataSource.getConnection()) {
            otherInstance.setAutoCommit(false);
            try (Statement st = otherInstance.createStatement()) {
                st.execute("SELECT pg_advisory_xact_lock(" + OutboxDispatcher.ADVISORY_LOCK_KEY + ")");
            }

            assertThat(dispatcher.dispatchOnce()).isZero();
            assertThat(status(rowId)).isEqualTo("PENDING");

            otherInstance.rollback();
        }

        dispatcher.dispatchOnce();
        assertThat(status(rowId)).isEqualTo("PUBLISHED");
    }

    @Test
    void concurrentInstancesPublishEachRowOnceAndInOrder() throws Exception {
        int instances = 4;
        List<UUID> sagas = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            sagas.add(UUID.randomUUID());
        }
        tx.executeWithoutResult(s -> sagas.forEach(saga -> {
            writer.append(new ReserveBalance(saga, "ACC-001", 1));
            writer.append(new ReserveBalance(saga, "ACC-001", 2));
        }));

        // Each dispatcher stands for one replica: its own object, all sharing one database and one broker.
        ExecutorService pool = Executors.newFixedThreadPool(instances);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> runs = new ArrayList<>();
        try {
            for (int i = 0; i < instances; i++) {
                OutboxDispatcher instance = new OutboxDispatcher(namedJdbc, kafka, tx, clock, props);
                runs.add(pool.submit(() -> {
                    start.await();
                    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                    while (unsent(sagas) > 0 && System.nanoTime() < deadline) {
                        instance.dispatchOnce();
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> run : runs) {
                run.get(60, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(unsent(sagas)).isZero();
        Map<String, List<SagaMessage>> bySaga = new java.util.HashMap<>();
        for (ConsumerRecord<String, String> r : consumeAll(Topics.PAYMENT_COMMANDS, sagas, 2 * sagas.size())) {
            bySaga.computeIfAbsent(r.key(), k -> new ArrayList<>()).add(codec.decode(r.value()));
        }
        for (UUID saga : sagas) {
            assertThat(bySaga.get(saga.toString()))
                    .as("saga %s", saga)
                    .containsExactly(new ReserveBalance(saga, "ACC-001", 1), new ReserveBalance(saga, "ACC-001", 2));
        }
    }

    // ---- helpers ----

    /**
     * Only the ReserveBalance rows this test appended: the balance listener answers each published one with a
     * BalanceReserved of its own, which would otherwise count as unsent.
     */
    private int unsent(List<UUID> sagas) {
        return jdbc.queryForObject("""
                select count(*) from outbox
                where saga_id = any(?) and message_type = 'ReserveBalance' and status <> 'PUBLISHED'""",
                Integer.class,
                (Object) sagas.toArray(UUID[]::new));
    }

    /**
     * Records of the given sagas. Keeps polling for a quiet second after the expected count arrives, so a
     * duplicate published late is still caught.
     */
    private List<ConsumerRecord<String, String>> consumeAll(String topic, List<UUID> sagas, int expected) {
        java.util.Set<String> keys = new java.util.HashSet<>();
        sagas.forEach(s -> keys.add(s.toString()));
        Map<String, Object> cfg = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka().getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> out = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cfg)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            long quietUntil = Long.MAX_VALUE;
            while (System.nanoTime() < Math.min(deadline, quietUntil)) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(200))) {
                    if (keys.contains(r.key())) {
                        out.add(r);
                    }
                }
                if (out.size() >= expected && quietUntil == Long.MAX_VALUE) {
                    quietUntil = System.nanoTime() + Duration.ofSeconds(1).toNanos();
                }
            }
        }
        return out;
    }

    private List<ConsumerRecord<String, String>> distinctByEventId(List<ConsumerRecord<String, String>> records) {
        Map<String, ConsumerRecord<String, String>> byId = new java.util.LinkedHashMap<>();
        for (ConsumerRecord<String, String> r : records) {
            byId.putIfAbsent(new String(r.headers().lastHeader("event-id").value()), r);
        }
        return new ArrayList<>(byId.values());
    }

    private void append(SagaMessage m) {
        tx.executeWithoutResult(s -> writer.append(m));
    }

    /** Dispatches until the saga has no unsent rows, advancing the clock past any backoff each round. */
    private void drain(UUID saga) {
        Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(100)).untilAsserted(() -> {
            clock.advance(Duration.ofSeconds(61));
            dispatcher.dispatchOnce();
            assertThat(jdbc.queryForObject(
                            "select count(*) from outbox where saga_id = ? and status <> 'PUBLISHED'",
                            Integer.class,
                            saga))
                    .isZero();
        });
    }

    private void insertRaw(UUID saga, String topic, String status, int attempts) {
        jdbc.update(
                "insert into outbox (saga_id, topic, message_type, payload, status, attempts, next_attempt_at, created_at)"
                        + " values (?, ?, 'BalanceReserved', cast(? as jsonb), ?, ?, ?, ?)",
                saga,
                topic,
                codec.encode(new BalanceReserved(saga)),
                status,
                attempts,
                OffsetDateTime.ofInstant(clock.instant(), java.time.ZoneOffset.UTC),
                OffsetDateTime.ofInstant(clock.instant(), java.time.ZoneOffset.UTC));
    }

    private int count(UUID saga) {
        return jdbc.queryForObject("select count(*) from outbox where saga_id = ?", Integer.class, saga);
    }

    private List<Long> ids(UUID saga) {
        return jdbc.queryForList("select id from outbox where saga_id = ? order by id", Long.class, saga);
    }

    private List<String> statuses(UUID saga) {
        return jdbc.queryForList("select status from outbox where saga_id = ? order by id", String.class, saga);
    }

    private String status(long id) {
        return jdbc.queryForObject("select status from outbox where id = ?", String.class, id);
    }

    private int attempts(UUID saga, int index) {
        return jdbc.queryForObject("select attempts from outbox where id = ?", Integer.class, ids(saga).get(index));
    }

    private OffsetDateTime nextAttemptAt(long id) {
        return jdbc.queryForObject("select next_attempt_at from outbox where id = ?", OffsetDateTime.class, id);
    }

    private OffsetDateTime publishedAt(long id) {
        return jdbc.queryForObject("select published_at from outbox where id = ?", OffsetDateTime.class, id);
    }

    private List<ConsumerRecord<String, String>> consume(String topic, UUID key, int expected) {
        return consume(topic, key, expected, Duration.ofSeconds(15));
    }

    /** Fresh consumer per call; returns records of the given key, waiting up to the timeout for the expected count. */
    private List<ConsumerRecord<String, String>> consume(String topic, UUID key, int expected, Duration timeout) {
        Map<String, Object> cfg = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka().getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> out = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cfg)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline && (out.size() < expected || expected == 0)) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(200))) {
                    if (r.key().equals(key.toString())) {
                        out.add(r);
                    }
                }
            }
        }
        return out;
    }
}
