package com.boletopay.participant;

import com.boletopay.settlement.SettlementProperties;
import com.boletopay.settlement.SettlementUnavailableException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import java.time.Duration;
import java.util.function.Supplier;
import org.springframework.stereotype.Component;

/** Retry wraps the circuit breaker: every attempt counts against the breaker window. */
@Component
public class SettlementResilience {

    private final Retry retry;
    private final CircuitBreaker circuitBreaker;

    public SettlementResilience(SettlementProperties props) {
        this.retry = Retry.of("settlement", RetryConfig.custom()
                .maxAttempts(props.retry().maxAttempts())
                .intervalFunction(IntervalFunction.ofExponentialRandomBackoff(props.retry().initialBackoff(), 2.0, 0.2))
                .retryExceptions(SettlementUnavailableException.class)
                .build());
        this.circuitBreaker = CircuitBreaker.of("settlement", CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(10)
                .failureRateThreshold(50)
                .minimumNumberOfCalls(5)
                .waitDurationInOpenState(Duration.ofSeconds(10))
                .recordExceptions(SettlementUnavailableException.class)
                .build());
    }

    public <T> T execute(Supplier<T> call) {
        return Retry.decorateSupplier(retry, CircuitBreaker.decorateSupplier(circuitBreaker, call)).get();
    }

    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }
}
