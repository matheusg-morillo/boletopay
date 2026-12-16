package com.boletopay.payment.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.boleto.BoletoParser;
import com.boletopay.payment.domain.saga.TransitionRecord;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.IntegrationTest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestClient;

@ExtendWith(OutputCaptureExtension.class)
class SagaEndToEndIT extends IntegrationTest {

    @Autowired JdbcTemplate jdbc;
    @Autowired SagaRepository sagas;
    @Autowired BoletoParser parser;

    private final RestClient http = RestClient.builder().baseUrl("http://localhost:" + PORT).build();

    private UUID post(String code, String account) {
        JsonNode body = http.post().uri("/api/v1/payments").contentType(MediaType.APPLICATION_JSON)
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .body(Map.of("code", code, "payerAccountId", account))
                .retrieve().body(JsonNode.class);
        return UUID.fromString(body.get("workflowId").asText());
    }

    private String reservationStatus(UUID id) {
        return jdbc.queryForObject("SELECT status FROM reservation WHERE saga_id = ?", String.class, id);
    }

    @Test
    void happyPathReachesDoneAndCaptures() {
        String acc = newAccount(100_000);
        UUID id = post(DemoBoletos.HAPPY_150_00, acc);

        driveUntil(id, SagaState.DONE);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(reservationStatus(id)).isEqualTo("CAPTURED");
            assertThat(balanceOf(acc)).isEqualTo(100_000 - 15_000);
        });
        assertThat(sagas.history(id)).anySatisfy(t -> {
            assertThat(t.from()).isEqualTo(SagaState.RESERVED_BALANCE);
            assertThat(t.to()).isEqualTo(SagaState.SETTLEMENT_SENT);
            assertThat(t.trigger()).isEqualTo("SETTLEMENT_ACCEPTED");
        });
    }

    @Test
    void amount66RejectsAndReleases() {
        String acc = newAccount(100_000);
        UUID id = post(DemoBoletos.REJECT_150_66, acc);

        driveUntil(id, SagaState.REJECTED);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(
                () -> assertThat(reservationStatus(id)).isEqualTo("RELEASED"));

        assertThat(sagas.findById(id).orElseThrow().reason()).isEqualTo("SETTLEMENT_REJECTED");
        assertThat(balanceOf(acc)).isEqualTo(100_000);
    }

    @Test
    void amount77ParksThenReconcilesToDoneWithoutReleasing() {
        String acc = newAccount(100_000);
        UUID id = post(DemoBoletos.PARK_150_77, acc);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(sagas.history(id))
                .extracting(TransitionRecord::trigger).contains("SETTLEMENT_OUTCOME_UNKNOWN"));
        assertThat(reservationStatus(id)).isEqualTo("HELD");
        // Each hung settle call counts as a failure, which can open the breaker and hide the mock from the queries.
        resilience.circuitBreaker().reset();

        driveUntil(id, SagaState.DONE);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(
                () -> assertThat(reservationStatus(id)).isEqualTo("CAPTURED"));
        assertThat(balanceOf(acc)).isEqualTo(100_000 - 15_077);
        assertThat(sagas.history(id)).extracting(TransitionRecord::trigger)
                .containsSubsequence("SETTLEMENT_OUTCOME_UNKNOWN", "SETTLEMENT_CONFIRMED");
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = 'ReleaseReservation'",
                Integer.class, id)).isZero();
    }

    @Test
    void amount99RetriesAndReachesDone() {
        UUID id = post(DemoBoletos.RETRY_150_99, newAccount(100_000));

        driveUntil(id, SagaState.DONE);

        assertThat(sagas.history(id)).extracting(TransitionRecord::trigger).doesNotContain("SETTLEMENT_OUTCOME_UNKNOWN");
    }

    @Test
    void logsNeverContainTheFullBarcode(CapturedOutput out) {
        UUID id = post(DemoBoletos.HAPPY_150_00, newAccount(100_000));
        driveUntil(id, SagaState.DONE);

        String parsedBarcode = parser.parse(DemoBoletos.HAPPY_150_00).barcode();
        assertThat(out.getAll())
                .doesNotContain(parsedBarcode)
                .doesNotContain(DemoBoletos.HAPPY_150_00.replaceAll("\\D", ""));
    }
}
