package com.boletopay.payment.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

class SchedulerClaimIT extends IntegrationTest {

    @Autowired ReconcileSettlementsUseCase job;
    @Autowired SagaRepository sagas;
    @Autowired JdbcTemplate jdbc;

    @Test
    void claimsEveryWaitingState() {
        poller.pause();
        UUID reserved = insert(SagaState.RESERVED_BALANCE);
        UUID sent = insert(SagaState.SETTLEMENT_SENT);
        UUID unknown = insert(SagaState.SETTLEMENT_UNKNOWN);
        UUID validated = insert(SagaState.VALIDATED);

        int claimed;
        do {
            claimed = job.runOnce();
        } while (claimed > 0);

        assertThat(sagas.findById(reserved).orElseThrow().state()).isEqualTo(SagaState.SETTLEMENT_UNKNOWN);
        assertThat(queries(sent)).isEqualTo(1);
        assertThat(queries(unknown)).isEqualTo(1);
        assertThat(sagas.findById(validated).orElseThrow().state()).isEqualTo(SagaState.VALIDATED);
        assertThat(queries(validated)).isZero();
    }

    @Test
    void noHttpCallsDuringRunOnce() {
        poller.pause();
        UUID sent = insert(SagaState.SETTLEMENT_SENT);
        UUID unknown = insert(SagaState.SETTLEMENT_UNKNOWN);
        faults.unreachable.set(true);

        // Leftover sagas from other tests can fill a batch: run until both were followed up.
        await().atMost(Duration.ofSeconds(30)).until(() -> {
            job.runOnce();
            return queries(sent) > 0 && queries(unknown) > 0;
        });

        // The map is shared with earlier tests in this context, so only this test's keys are checked.
        assertThat(faults.queryCallsByKey).doesNotContainKeys("stl-" + sent, "stl-" + unknown);
    }

    private int queries(UUID id) {
        return jdbc.queryForObject(
                "SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = 'QuerySettlement'",
                Integer.class, id);
    }

    private UUID insert(SagaState state) {
        UUID id = UUID.randomUUID();
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        sagas.insert(new Saga(id, state, null, "TEST", "0", 15_000, "ACC", "stl-" + id, 0, 0,
                now.minusSeconds(5), now.plusSeconds(1800), now.minusSeconds(60), now.minusSeconds(30)));
        return id;
    }
}
