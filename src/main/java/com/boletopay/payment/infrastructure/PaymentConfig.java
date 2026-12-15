package com.boletopay.payment.infrastructure;

import com.boletopay.payment.application.ReconcileSettlements;
import com.boletopay.payment.application.SagaOrchestrator;
import com.boletopay.payment.application.port.SettlementStatusGateway;
import com.boletopay.payment.domain.boleto.BoletoParser;
import com.boletopay.payment.domain.saga.IdempotencyRepository;
import com.boletopay.payment.domain.saga.SagaRepository;
import com.boletopay.payment.infrastructure.scheduling.ReconciliationProperties;
import com.boletopay.payment.infrastructure.scheduling.SagaProperties;
import com.boletopay.shared.application.port.out.EventPublisher;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Wires the payment objects that take configuration values or are framework-free. */
@Configuration
public class PaymentConfig {

    @Bean
    BoletoParser boletoParser(Clock clock) {
        return new BoletoParser(clock);
    }

    @Bean
    SagaOrchestrator sagaOrchestrator(SagaRepository sagas, IdempotencyRepository idempotency,
            EventPublisher publisher, SagaProperties props, Clock clock) {
        return new SagaOrchestrator(sagas, idempotency, publisher, props.settlementWindow(), clock);
    }

    @Bean
    ReconcileSettlements reconcileSettlements(SagaRepository sagas, SagaOrchestrator orchestrator,
            SettlementStatusGateway settlement, ReconciliationProperties props, Clock clock) {
        return new ReconcileSettlements(sagas, orchestrator, settlement,
                new ReconcileSettlements.Settings(props.staleAfter(), props.lease(), props.batch()), clock);
    }
}
