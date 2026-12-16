package com.boletopay.payment.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.TransitionRecord;
import com.boletopay.payment.domain.saga.Trigger;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.messaging.Topics;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.IntegrationTest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestClient;

class SagaFlowToSettlementIT extends IntegrationTest {

    @Autowired JdbcTemplate jdbc;
    @Autowired SagaRepository sagas;
    @Autowired SagaOrchestratorService orchestrator;

    private final RestClient http = RestClient.builder()
            .baseUrl("http://localhost:" + PORT)
            .defaultStatusHandler(HttpStatusCode::isError, (req, res) -> {})
            .build();

    private UUID post(String account) {
        JsonNode body = http.post().uri("/api/v1/payments").contentType(MediaType.APPLICATION_JSON)
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .body(Map.of("code", DemoBoletos.HAPPY_150_00, "payerAccountId", account))
                .retrieve().body(JsonNode.class);
        return UUID.fromString(body.get("workflowId").asText());
    }

    private List<SagaState> toStates(UUID id) {
        return sagas.history(id).stream().map(TransitionRecord::to).toList();
    }

    @Test
    void validPaymentSendsSettlementWithKeyAndCommand() {
        // Hold the SettlePayment in the outbox so the saga is observed before settlement answers.
        poller.pause();
        String acc = newAccount(1_000_000);
        UUID id = post(acc);

        dispatchUntilBalanceReserved(id);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(
                () -> assertThat(sagas.findById(id).orElseThrow().state()).isEqualTo(SagaState.RESERVED_BALANCE));

        assertThat(toStates(id)).containsExactly(SagaState.RECEIVED, SagaState.VALIDATED, SagaState.RESERVED_BALANCE);
        Saga saga = sagas.findById(id).orElseThrow();
        assertThat(saga.settlementKey()).isEqualTo("stl-" + id);
        assertThat(saga.nextAttemptAt()).isEqualTo(saga.updatedAt().plusSeconds(30));
        assertThat(jdbc.queryForObject("SELECT status FROM reservation WHERE saga_id = ?", String.class, id))
                .isEqualTo("HELD");
        assertThat(balanceOf(acc)).isEqualTo(1_000_000 - 15_000);
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM outbox
                WHERE saga_id = ? AND message_type = 'SettlePayment' AND status = 'PENDING'""",
                Integer.class, id)).isEqualTo(1);
    }

    @Test
    void insufficientFundsRejectsWithoutReservation() {
        UUID id = post(newAccount(100));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(
                () -> assertThat(sagas.findById(id).orElseThrow().state()).isEqualTo(SagaState.REJECTED));

        assertThat(sagas.findById(id).orElseThrow().reason()).isEqualTo("INSUFFICIENT_FUNDS");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM reservation WHERE saga_id = ? AND status <> 'DECLINED'",
                Integer.class, id)).isZero();
    }

    @Test
    void lateEventOnTerminalSagaIsNoOp() {
        UUID id = post(newAccount(100));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(
                () -> assertThat(sagas.findById(id).orElseThrow().state()).isEqualTo(SagaState.REJECTED));
        int before = sagas.history(id).size();

        orchestrator.handle(new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.SETTLED));

        assertThat(sagas.findById(id).orElseThrow().state()).isEqualTo(SagaState.REJECTED);
        assertThat(sagas.history(id)).hasSize(before);
    }

    @Test
    void unknownSagaIsIgnored() {
        orchestrator.apply(UUID.randomUUID(), Trigger.BARCODE_VALIDATED);
    }

    @Test
    void undecodableMessageGoesToDlq() {
        String key = UUID.randomUUID().toString();
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka().getBootstrapServers());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            producer.send(new ProducerRecord<>(Topics.PAYMENT_EVENTS, key, "not json")).get();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }

        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka().getBootstrapServers());
        c.put(ConsumerConfig.GROUP_ID_CONFIG, "dlq-test-" + UUID.randomUUID());
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(c)) {
            consumer.subscribe(List.of(Topics.DLQ));
            await().atMost(Duration.ofSeconds(30)).until(() -> {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
                    if (key.equals(r.key())) {
                        return "not json".equals(r.value());
                    }
                }
                return false;
            });
        }
    }
}
