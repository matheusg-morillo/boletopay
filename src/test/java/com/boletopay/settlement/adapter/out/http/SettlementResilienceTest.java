package com.boletopay.settlement.adapter.out.http;

import com.boletopay.settlement.config.SettlementProperties;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

class SettlementResilienceTest {

    private static CircuitBreakerConfig breakerFor(Map<String, String> config) {
        SettlementProperties props = new Binder(new MapConfigurationPropertySource(config))
                .bindOrCreate("settlement", SettlementProperties.class);
        return new SettlementResilience(props).circuitBreaker().getCircuitBreakerConfig();
    }

    @Test
    void breakerDefaultsMatchTheDocumentedTimings() {
        CircuitBreakerConfig c = breakerFor(Map.of());
        assertThat(c.getSlidingWindowType()).isEqualTo(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED);
        assertThat(c.getSlidingWindowSize()).isEqualTo(10);
        assertThat(c.getFailureRateThreshold()).isEqualTo(50f);
        assertThat(c.getMinimumNumberOfCalls()).isEqualTo(5);
        assertThat(c.getWaitIntervalFunctionInOpenState().apply(1)).isEqualTo(10_000L);
    }

    @Test
    void breakerSettingsAreReadFromConfiguration() {
        CircuitBreakerConfig c = breakerFor(Map.of(
                "settlement.circuit-breaker.sliding-window-type", "TIME_BASED",
                "settlement.circuit-breaker.sliding-window-size", "4",
                "settlement.circuit-breaker.failure-rate-threshold", "25",
                "settlement.circuit-breaker.minimum-number-of-calls", "2",
                "settlement.circuit-breaker.wait-duration-in-open-state", "3s"));
        assertThat(c.getSlidingWindowType()).isEqualTo(CircuitBreakerConfig.SlidingWindowType.TIME_BASED);
        assertThat(c.getSlidingWindowSize()).isEqualTo(4);
        assertThat(c.getFailureRateThreshold()).isEqualTo(25f);
        assertThat(c.getMinimumNumberOfCalls()).isEqualTo(2);
        assertThat(c.getWaitIntervalFunctionInOpenState().apply(1)).isEqualTo(3_000L);
    }
}
