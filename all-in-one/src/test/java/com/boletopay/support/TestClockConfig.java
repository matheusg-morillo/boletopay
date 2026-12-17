package com.boletopay.support;

import com.boletopay.payment.adapter.out.balance.HttpAccountDirectory;
import com.boletopay.settlement.adapter.out.http.HttpSettlementProvider;
import com.boletopay.shared.adapter.out.outbox.OutboxDispatcher;
import com.boletopay.shared.adapter.out.outbox.OutboxWriter;
import java.time.Instant;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

@TestConfiguration
public class TestClockConfig {
  @Bean
  @Primary
  MutableClock mutableClock() {
    return new MutableClock(Instant.parse("2026-01-15T12:00:00Z"));
  }

  @Bean
  @Primary
  FaultInjectingSettlementProvider faultInjectingSettlementProvider(HttpSettlementProvider http) {
    return new FaultInjectingSettlementProvider(http);
  }

  @Bean
  @Primary
  FaultInjectingAccountDirectory faultInjectingAccountDirectory(HttpAccountDirectory http) {
    return new FaultInjectingAccountDirectory(http);
  }

  @Bean
  @Primary
  FaultInjectingEventPublisher faultInjectingEventPublisher(OutboxWriter writer) {
    return new FaultInjectingEventPublisher(writer);
  }

  @Bean
  PausableOutboxPoller pausableOutboxPoller(OutboxDispatcher dispatcher) {
    return new PausableOutboxPoller(dispatcher);
  }
}
