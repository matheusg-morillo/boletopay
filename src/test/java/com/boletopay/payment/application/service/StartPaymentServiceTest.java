package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.StartPaymentCommand;
import com.boletopay.payment.application.port.in.PaymentRejectedException;
import com.boletopay.payment.application.port.in.PaymentRejection;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.boletopay.payment.application.port.out.AccountDirectory;
import com.boletopay.payment.domain.boleto.BoletoParser;
import com.boletopay.payment.application.port.out.IdempotencyRepository;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.TransitionRecord;
import com.boletopay.shared.application.port.out.EventPublisher;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.support.BoletoTestFactory;
import com.boletopay.support.DemoBoletos;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Plain JUnit: the use case and orchestrator are wired by hand over in-memory fakes. */
class StartPaymentServiceTest {

    private final Clock clock = Clock.fixed(Instant.parse("2026-01-15T12:00:00Z"), ZoneOffset.UTC);
    private final FakeAccounts accounts = new FakeAccounts();
    private final FakeSagas sagas = new FakeSagas();
    private final FakeIdempotency idempotency = new FakeIdempotency();
    private final FakeEvents events = new FakeEvents();
    private final StartPaymentService startPayment = new StartPaymentService(
            new BoletoParser(clock), accounts,
            new SagaOrchestratorService(sagas, idempotency, events, Duration.ofMinutes(5), Duration.ofSeconds(30), Duration.ofSeconds(2), clock), sagas);

    @Test
    void unknownAccountIsRejectedBeforeAnySagaExists() {
        var command = new StartPaymentCommand("k1", DemoBoletos.HAPPY_150_00, "ghost");

        assertThatThrownBy(() -> startPayment.start(command))
                .isInstanceOfSatisfying(PaymentRejectedException.class,
                        e -> assertThat(e.reason()).isEqualTo(PaymentRejection.UNKNOWN_ACCOUNT));
        assertThat(sagas.byId).isEmpty();
        assertThat(idempotency.byKey).isEmpty();
        assertThat(events.messages).isEmpty();
    }

    @Test
    void replayWithSameBodyReturnsOriginalWorkflow() {
        accounts.known.add("acc-1");
        var command = new StartPaymentCommand("k1", DemoBoletos.HAPPY_150_00, "acc-1");

        var first = startPayment.start(command);
        var second = startPayment.start(command);

        assertThat(first.created()).isTrue();
        assertThat(first.state()).isEqualTo("RECEIVED");
        assertThat(second.created()).isFalse();
        assertThat(second.workflowId()).isEqualTo(first.workflowId());
        assertThat(second.state()).isEqualTo("RECEIVED");
        assertThat(events.messages).hasSize(1).first().isInstanceOf(SagaMessage.ValidateBarcode.class);
    }

    @Test
    void reuseWithDifferentBodyIsRejected() {
        accounts.known.add("acc-1");
        accounts.known.add("acc-2");
        startPayment.start(new StartPaymentCommand("k1", DemoBoletos.HAPPY_150_00, "acc-1"));

        assertThatThrownBy(() -> startPayment.start(new StartPaymentCommand("k1", DemoBoletos.HAPPY_150_00, "acc-2")))
                .isInstanceOfSatisfying(PaymentRejectedException.class,
                        e -> assertThat(e.reason()).isEqualTo(PaymentRejection.IDEMPOTENCY_KEY_REUSED));
        assertThat(events.messages).hasSize(1);
    }

    @Test
    void referenceQuantityBoletoIsRejected() {
        accounts.known.add("acc-1");
        String quantity = BoletoTestFactory.arrecadacaoLinha('1', '7', 1000);

        assertThatThrownBy(() -> startPayment.start(new StartPaymentCommand("k1", quantity, "acc-1")))
                .isInstanceOfSatisfying(PaymentRejectedException.class,
                        e -> assertThat(e.reason()).isEqualTo(PaymentRejection.AMOUNT_NOT_MONETARY));
        assertThat(sagas.byId).isEmpty();
    }

    static class FakeAccounts implements AccountDirectory {
        final List<String> known = new ArrayList<>();

        @Override
        public boolean exists(String accountId) {
            return known.contains(accountId);
        }
    }

    static class FakeSagas implements SagaRepository {
        final Map<UUID, Saga> byId = new HashMap<>();

        @Override
        public void insert(Saga s) {
            byId.put(s.id(), s);
        }

        @Override
        public Optional<Saga> findById(UUID id) {
            return Optional.ofNullable(byId.get(id));
        }

        @Override
        public Optional<Saga> lockById(UUID id) {
            return findById(id);
        }

        @Override
        public void update(Saga s) {
            byId.put(s.id(), s);
        }

        @Override
        public List<UUID> findTimedOut(Instant now, int limit) {
            return List.of();
        }

        @Override
        public List<Saga> claimDue(Instant now, Duration lease, int limit) {
            return List.of();
        }

        @Override
        public void recordTransition(UUID sagaId, SagaState from, SagaState to, String trigger, Instant at) {}

        @Override
        public List<TransitionRecord> history(UUID sagaId) {
            return List.of();
        }
    }

    static class FakeIdempotency implements IdempotencyRepository {
        final Map<String, IdempotencyRecord> byKey = new HashMap<>();

        @Override
        public boolean insertIfAbsent(String key, String requestHash, UUID sagaId) {
            return byKey.putIfAbsent(key, new IdempotencyRecord(key, requestHash, sagaId)) == null;
        }

        @Override
        public Optional<IdempotencyRecord> find(String key) {
            return Optional.ofNullable(byKey.get(key));
        }
    }

    static class FakeEvents implements EventPublisher {
        final List<SagaMessage> messages = new ArrayList<>();

        @Override
        public void append(SagaMessage message) {
            messages.add(message);
        }

        @Override
        public boolean hasUnsent(UUID sagaId, String messageType) {
            return false;
        }
    }
}
