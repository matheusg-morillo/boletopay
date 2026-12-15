package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.StartPaymentUseCase;
import com.boletopay.payment.application.port.in.StartPaymentCommand;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.FaultInjectingEventPublisher;
import com.boletopay.support.IntegrationTest;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

/** The idempotency row, the saga row and the ValidateBarcode outbox row commit together or not at all. */
class StartPaymentIT extends IntegrationTest {

    @Autowired StartPaymentUseCase startPayment;
    @Autowired JdbcTemplate jdbc;

    @Test
    void sagaAndOutboxCommitTogether() {
        String key = UUID.randomUUID().toString();
        String account = newAccount(100_000);
        var command = new StartPaymentCommand(key, DemoBoletos.HAPPY_150_00, account);
        Thread caller = Thread.currentThread();
        publisherFaults.failWhen.set(m -> Thread.currentThread() == caller && m instanceof SagaMessage.ValidateBarcode);

        assertThatThrownBy(() -> startPayment.start(command))
                .isInstanceOf(FaultInjectingEventPublisher.InjectedFailure.class);

        assertThat(publisherFaults.failed).hasSize(1);
        UUID failedSaga = publisherFaults.failed.get(0).sagaId();
        assertThat(count("SELECT count(*) FROM idempotency_key WHERE key = ?", key)).isZero();
        assertThat(count("SELECT count(*) FROM saga WHERE id = ? OR payer_account_id = ?", failedSaga, account)).isZero();
        assertThat(count("SELECT count(*) FROM saga_transition WHERE saga_id = ?", failedSaga)).isZero();
        assertThat(count("SELECT count(*) FROM outbox WHERE saga_id = ?", failedSaga)).isZero();

        publisherFaults.failWhen.set(null);
        StartPaymentUseCase.Result retried = startPayment.start(command);

        assertThat(retried.created()).isTrue();
        assertThat(retried.state()).isEqualTo("RECEIVED");
        assertThat(count("SELECT count(*) FROM saga WHERE payer_account_id = ?", account)).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = 'ValidateBarcode'",
                retried.workflowId())).isEqualTo(1);
    }

    private long count(String sql, Object... args) {
        return jdbc.queryForObject(sql, Long.class, args);
    }
}
