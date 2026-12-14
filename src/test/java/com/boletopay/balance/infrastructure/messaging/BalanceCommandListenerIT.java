package com.boletopay.balance.infrastructure.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.boletopay.shared.messaging.Topics;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.IntegrationTest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestClient;

class BalanceCommandListenerIT extends IntegrationTest {

    @Autowired BalanceCommandListener listener;
    @Autowired JdbcTemplate jdbc;

    private final RestClient http = RestClient.builder().baseUrl("http://localhost:" + PORT).build();

    private UUID post(String code, String account) {
        JsonNode body = http.post().uri("/api/v1/payments").contentType(MediaType.APPLICATION_JSON)
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .body(Map.of("code", code, "payerAccountId", account))
                .retrieve().body(JsonNode.class);
        return UUID.fromString(body.get("workflowId").asText());
    }

    private int count(String sql, Object... args) {
        return jdbc.queryForObject(sql, Integer.class, args);
    }

    private int reservations(UUID id) {
        return count("SELECT count(*) FROM reservation WHERE saga_id = ?", id);
    }

    private boolean reachedState(UUID id, String state) {
        return count("SELECT count(*) FROM saga_transition WHERE saga_id = ? AND to_state = ?", id, state) > 0;
    }

    /** True once the group has committed (so processed without error) every record currently on payment.commands. */
    private boolean groupCaughtUp(String group) {
        Properties p = new Properties();
        p.put("bootstrap.servers", kafka().getBootstrapServers());
        try (Admin admin = Admin.create(p)) {
            var ends = admin.describeTopics(List.of(Topics.PAYMENT_COMMANDS)).allTopicNames().get()
                    .get(Topics.PAYMENT_COMMANDS).partitions().stream()
                    .map(i -> new TopicPartition(Topics.PAYMENT_COMMANDS, i.partition()))
                    .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
            var end = admin.listOffsets(ends).all().get();
            Map<TopicPartition, OffsetAndMetadata> committed =
                    admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
            return end.entrySet().stream().allMatch(e -> e.getValue().offset() == 0
                    || (committed.containsKey(e.getKey())
                            && committed.get(e.getKey()).offset() >= e.getValue().offset()));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void ignoresValidationCommands() {
        // Hold the outbox so each hop is released by hand and the saga cannot race ahead to RESERVE.
        dispatcher.pause();
        String acc = newAccount(100_000);
        UUID id = post(DemoBoletos.HAPPY_150_00, acc);

        // Hop 1: ValidateBarcode reaches payment.commands, where both groups read it.
        dispatcher.dispatchOnce();
        await().atMost(Duration.ofSeconds(30)).until(() ->
                count("SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = 'BarcodeValidated'", id) == 1);
        // Validation group answered. The balance group must also have consumed and committed past the record,
        // which only happens when its listener returned normally (an exception would retry, not commit).
        await().atMost(Duration.ofSeconds(30)).until(() -> groupCaughtUp("balance"));
        assertThat(reservations(id)).isZero();

        // Hop 2: BarcodeValidated reaches the orchestrator. RESERVE is queued but not yet dispatched.
        dispatcher.dispatchOnce();
        await().atMost(Duration.ofSeconds(30)).until(() -> reachedState(id, "VALIDATED"));
        assertThat(count("SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = 'ReserveBalance' "
                + "AND status = 'PENDING'", id)).isEqualTo(1);
        assertThat(reservations(id)).isZero();

        // Bounded window after VALIDATED: the ValidateBarcode must not have been dead-lettered by any group.
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka().getBootstrapServers());
        c.put(ConsumerConfig.GROUP_ID_CONFIG, "dlq-test-" + UUID.randomUUID());
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        Set<String> dlqKeys = new HashSet<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(c)) {
            consumer.subscribe(List.of(Topics.DLQ));
            await().during(Duration.ofSeconds(5)).atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    dlqKeys.add(r.key());
                }
                assertThat(dlqKeys).doesNotContain(id.toString());
            });
        }

        // Release RESERVE: the balance group still does its own job exactly once.
        dispatcher.resume();
        await().atMost(Duration.ofSeconds(30)).until(() -> reservations(id) == 1);
    }

    @Test
    void reservesExactlyOnceAcrossGroups() {
        String acc = newAccount(100_000);
        UUID id = post(DemoBoletos.HAPPY_150_00, acc);

        await().atMost(Duration.ofSeconds(30)).until(() -> reachedState(id, "RESERVED_BALANCE"));

        assertThat(reservations(id)).isEqualTo(1);
        assertThat(balanceOf(acc)).isEqualTo(85_000);
        assertThat(count("SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = 'BalanceReserved'", id))
                .isEqualTo(1);
    }
}
