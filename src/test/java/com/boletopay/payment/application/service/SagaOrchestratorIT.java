package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.SagaOrchestratorUseCase;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.TransitionRecord;
import com.boletopay.payment.domain.saga.Trigger;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.IntegrationTest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

class SagaOrchestratorIT extends IntegrationTest {

    @Autowired SagaRepository sagas;
    @Autowired SagaOrchestratorUseCase orchestrator;

    private final RestClient http = RestClient.builder().baseUrl("http://localhost:" + PORT).build();

    @Test
    void inconclusiveBacksOffExponentiallyAfterEnteringUnknown() {
        JsonNode body = http.post().uri("/api/v1/payments").contentType(MediaType.APPLICATION_JSON)
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .body(Map.of("code", DemoBoletos.HAPPY_150_00, "payerAccountId", newAccount(1_000_000)))
                .retrieve().body(JsonNode.class);
        UUID id = UUID.fromString(body.get("workflowId").asText());
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(
                sagas.history(id).stream().map(TransitionRecord::to)).contains(SagaState.SETTLEMENT_SENT));

        orchestrator.apply(id, Trigger.SETTLEMENT_OUTCOME_UNKNOWN);
        Saga s = sagas.findById(id).orElseThrow();
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
        assertThat(s.attempts()).isZero();
        assertThat(s.nextAttemptAt()).isEqualTo(clock.instant().truncatedTo(ChronoUnit.MICROS));

        orchestrator.recordInconclusive(id);
        s = sagas.findById(id).orElseThrow();
        assertThat(s.attempts()).isEqualTo(1);
        assertThat(s.nextAttemptAt()).isEqualTo(clock.instant().truncatedTo(ChronoUnit.MICROS).plusSeconds(10));
        assertThat(s.state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);

        orchestrator.recordInconclusive(id);
        s = sagas.findById(id).orElseThrow();
        assertThat(s.attempts()).isEqualTo(2);
        assertThat(s.nextAttemptAt()).isEqualTo(clock.instant().truncatedTo(ChronoUnit.MICROS).plusSeconds(20));
    }

    @Test
    void inconclusiveIsNoOpOnTerminalSaga() {
        UUID id = UUID.randomUUID();
        java.time.Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        sagas.insert(new Saga(id, SagaState.DONE, null, "SETTLEMENT_CONFIRMED", "0", 100, "ACC", "stl-" + id, 2, 0,
                now.minusSeconds(60), now.plusSeconds(1800), now.minusSeconds(120), now.minusSeconds(30)));
        Saga before = sagas.findById(id).orElseThrow();

        orchestrator.recordInconclusive(id);

        assertThat(sagas.findById(id).orElseThrow()).isEqualTo(before);
    }
}
