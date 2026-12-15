package com.boletopay.payment.adapter.in.scheduling;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import com.boletopay.shared.messaging.SagaMessage.ReleaseReservation;
import com.boletopay.shared.adapter.out.outbox.OutboxWriter;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.IntegrationTest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClient;

/** Reconciliation blocked on a hanging settlement call must not starve the outbox dispatcher. */
class SchedulerIsolationIT extends IntegrationTest {

    @Autowired ReconcileSettlementsUseCase job;
    @Autowired ThreadPoolTaskScheduler scheduler;
    @Autowired SagaRepository sagas;
    @Autowired OutboxWriter writer;
    @Autowired TransactionTemplate tx;
    @Autowired JdbcTemplate jdbc;

    private final RestClient http = RestClient.builder().baseUrl("http://localhost:" + PORT).build();

    @Test
    void dispatcherKeepsPublishingWhileReconciliationIsBlocked() throws Exception {
        UUID parked = post(DemoBoletos.PARK_150_77, newAccount(100_000));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(
                () -> assertThat(sagas.findById(parked).orElseThrow().state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN));
        resilience.circuitBreaker().reset();
        String key = "stl-" + parked;
        CountDownLatch gate = new CountDownLatch(1);
        faults.queryGates.put(key, gate);
        Future<?> reconciliation = null;
        try {
            // Same thread pool that runs the @Scheduled reconciliation and dispatcher triggers.
            reconciliation = scheduler.submit(() -> {
                while (!faults.queryCallsByKey.containsKey(key)) {
                    job.runOnce();
                }
            });
            await().atMost(Duration.ofSeconds(30)).until(() -> faults.queryCallsByKey.containsKey(key));

            UUID other = UUID.randomUUID();
            tx.executeWithoutResult(s -> writer.append(new ReleaseReservation(other)));

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(jdbc.queryForObject(
                            "SELECT status FROM outbox WHERE saga_id = ?", String.class, other))
                    .isEqualTo("PUBLISHED"));
        } finally {
            gate.countDown();
        }
        reconciliation.get();
    }

    private UUID post(String code, String account) {
        JsonNode body = http.post().uri("/api/v1/payments").contentType(MediaType.APPLICATION_JSON)
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .body(Map.of("code", code, "payerAccountId", account))
                .retrieve().body(JsonNode.class);
        return UUID.fromString(body.get("workflowId").asText());
    }
}
