package com.boletopay.settlement.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.shared.application.port.out.EventPublisher;
import com.boletopay.settlement.domain.SettleResult;
import com.boletopay.settlement.application.port.out.SettlementProvider;
import com.boletopay.settlement.config.SettlementProperties;
import com.boletopay.settlement.adapter.out.http.SettlementResilience;
import com.boletopay.settlement.domain.SettlementUnavailableException;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.transaction.support.TransactionOperations;

class SettlePaymentServiceTest {

    private final SettlementProvider client = mock(SettlementProvider.class);
    private final EventPublisher outbox = mock(EventPublisher.class);
    private SettlementResilience resilience;
    private SettlePaymentService participant;
    private final UUID id = UUID.randomUUID();
    private final SagaMessage.SettlePayment cmd = new SagaMessage.SettlePayment(id, "stl-" + id, 15_000);

    @BeforeEach
    void setUp() {
        resilience = new SettlementResilience(new SettlementProperties(
                "http://unused", Duration.ofSeconds(2), new SettlementProperties.Retry(3, Duration.ofMillis(1)),
                SettlementProperties.CircuitBreaker.defaults()));
        participant = new SettlePaymentService(client, resilience, outbox, TransactionOperations.withoutTransaction());
    }

    private SagaMessage appended() {
        ArgumentCaptor<SagaMessage> captor = ArgumentCaptor.forClass(SagaMessage.class);
        verify(outbox).append(captor.capture());
        return captor.getValue();
    }

    @Test
    void rejectionIsNotRetried() {
        when(client.settle(anyString(), anyLong())).thenReturn(SettleResult.REJECTED);

        participant.settle(cmd);

        verify(client, times(1)).settle(cmd.settlementKey(), 15_000);
        assertThat(appended()).isEqualTo(new SagaMessage.SettlementRejected(id));
    }

    @Test
    void timeoutsRetryThreeTimesThenReportUnknown() {
        when(client.settle(anyString(), anyLong())).thenThrow(new SettlementUnavailableException("timeout"));

        participant.settle(cmd);

        verify(client, times(3)).settle(cmd.settlementKey(), 15_000);
        assertThat(appended()).isEqualTo(new SagaMessage.SettlementOutcomeUnknown(id));
        verify(outbox, never()).append(new SagaMessage.SettlementRejected(id));
    }

    @Test
    void openCircuitReportsUnknownWithoutCalling() {
        resilience.circuitBreaker().transitionToOpenState();

        participant.settle(cmd);

        verify(client, never()).settle(any(), anyLong());
        assertThat(appended()).isEqualTo(new SagaMessage.SettlementOutcomeUnknown(id));
    }

    @Test
    void transientFailureThenSuccessConfirms() {
        when(client.settle(anyString(), anyLong()))
                .thenThrow(new SettlementUnavailableException("503"))
                .thenThrow(new SettlementUnavailableException("503"))
                .thenReturn(SettleResult.SETTLED);

        participant.settle(cmd);

        verify(client, times(3)).settle(cmd.settlementKey(), 15_000);
        assertThat(appended()).isEqualTo(new SagaMessage.SettlementConfirmed(id));
    }
}
