package com.boletopay.support;

import com.boletopay.settlement.HttpSettlementClient;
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
    FaultInjectingSettlementClient faultInjectingSettlementClient(HttpSettlementClient http) {
        return new FaultInjectingSettlementClient(http);
    }
}
