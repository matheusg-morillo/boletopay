package com.boletopay.payment.config;

import com.boletopay.payment.application.port.out.IdempotencyRepository;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.application.service.ReconcileSettlementsService;
import com.boletopay.payment.application.service.SagaOrchestratorService;
import com.boletopay.payment.domain.boleto.BoletoParser;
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
    SagaOrchestratorService sagaOrchestrator(SagaRepository sagas, IdempotencyRepository idempotency,
            EventPublisher publisher, SagaProperties props, Clock clock) {
        return new SagaOrchestratorService(sagas, idempotency, publisher, props.settlementWindow(),
                props.acceptTimeout(), props.pollInterval(), clock);
    }

    @Bean
    ReconcileSettlementsService reconcileSettlements(SagaRepository sagas, SagaOrchestratorService orchestrator,
            ReconciliationProperties props, Clock clock) {
        return new ReconcileSettlementsService(sagas, orchestrator,
                new ReconcileSettlementsService.Settings(props.lease(), props.batch()), clock);
    }
}
