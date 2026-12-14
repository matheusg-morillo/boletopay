package com.boletopay.settlement.infrastructure;

import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig.SlidingWindowType;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("settlement")
public record SettlementProperties(
        @DefaultValue("http://localhost:8080/mock-settlement") String baseUrl,
        @DefaultValue("2s") Duration timeout,
        @DefaultValue Retry retry,
        @DefaultValue CircuitBreaker circuitBreaker) {

    public record Retry(@DefaultValue("3") int maxAttempts, @DefaultValue("500ms") Duration initialBackoff) {}

    public record CircuitBreaker(
            @DefaultValue("COUNT_BASED") SlidingWindowType slidingWindowType,
            @DefaultValue("10") int slidingWindowSize,
            @DefaultValue("50") float failureRateThreshold,
            @DefaultValue("5") int minimumNumberOfCalls,
            @DefaultValue("10s") Duration waitDurationInOpenState) {

        public static CircuitBreaker defaults() {
            return new CircuitBreaker(SlidingWindowType.COUNT_BASED, 10, 50, 5, Duration.ofSeconds(10));
        }
    }
}
