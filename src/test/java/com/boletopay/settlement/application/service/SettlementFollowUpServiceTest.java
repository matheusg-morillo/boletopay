package com.boletopay.settlement.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.boletopay.settlement.adapter.out.http.SettlementResilience;
import com.boletopay.settlement.application.port.out.SettlementProvider;
import com.boletopay.settlement.config.SettlementProperties;
import com.boletopay.settlement.domain.CancelResult;
import com.boletopay.settlement.domain.QueryResult;
import com.boletopay.settlement.domain.SettlementUnavailableException;
import com.boletopay.shared.application.port.out.EventPublisher;
import com.boletopay.shared.messaging.SagaMessage;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.springframework.transaction.support.TransactionOperations;

class SettlementFollowUpServiceTest {

    private final SettlementProvider client = mock(SettlementProvider.class);
    private final EventPublisher outbox = mock(EventPublisher.class);
    private SettlementFollowUpService participant;
    private final UUID id = UUID.randomUUID();
    private final String key = "stl-" + id;

    @BeforeEach
    void setUp() {
        SettlementResilience resilience = new SettlementResilience(new SettlementProperties(
                "http://unused", Duration.ofSeconds(2), new SettlementProperties.Retry(3, Duration.ofMillis(1)),
                SettlementProperties.CircuitBreaker.defaults()));
        participant = new SettlementFollowUpService(client, resilience, outbox,
                TransactionOperations.withoutTransaction());
    }

    private SagaMessage appended() {
        ArgumentCaptor<SagaMessage> captor = ArgumentCaptor.forClass(SagaMessage.class);
        verify(outbox).append(captor.capture());
        return captor.getValue();
    }

    @ParameterizedTest
    @EnumSource(QueryResult.class)
    void queryPublishesStatus(QueryResult result) {
        when(client.query(key)).thenReturn(result);

        participant.query(new SagaMessage.QuerySettlement(id, key));

        assertThat(appended()).isEqualTo(new SagaMessage.SettlementStatus(id,
                SagaMessage.SettlementStatus.Status.valueOf(result.name())));
    }

    @Test
    void queryUnavailablePublishesUnreachable() {
        when(client.query(key)).thenThrow(new SettlementUnavailableException("down"));

        participant.query(new SagaMessage.QuerySettlement(id, key));

        assertThat(appended()).isEqualTo(
                new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.UNREACHABLE));
    }

    @ParameterizedTest
    @EnumSource(CancelResult.class)
    void cancelPublishesOutcome(CancelResult result) {
        when(client.cancel(key)).thenReturn(result);

        participant.cancel(new SagaMessage.CancelSettlement(id, key));

        assertThat(appended()).isEqualTo(new SagaMessage.SettlementCancelResult(id,
                SagaMessage.SettlementCancelResult.Outcome.valueOf(result.name())));
    }

    @Test
    void cancelUnavailablePublishesUnreachable() {
        when(client.cancel(key)).thenThrow(new SettlementUnavailableException("down"));

        participant.cancel(new SagaMessage.CancelSettlement(id, key));

        assertThat(appended()).isEqualTo(new SagaMessage.SettlementCancelResult(id,
                SagaMessage.SettlementCancelResult.Outcome.UNREACHABLE));
    }
}
