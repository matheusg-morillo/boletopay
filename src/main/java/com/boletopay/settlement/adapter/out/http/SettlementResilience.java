package com.boletopay.settlement.adapter.out.http;

import com.boletopay.settlement.application.port.out.CallProtection;
import com.boletopay.settlement.config.SettlementProperties;
import com.boletopay.settlement.domain.SettlementUnavailableException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import java.util.function.Supplier;
import org.springframework.stereotype.Component;

/** Retry wraps the circuit breaker: every attempt counts against the breaker window. */
@Component
public class SettlementResilience implements CallProtection {

    private final Retry retry;
    private final CircuitBreaker circuitBreaker;

    public SettlementResilience(SettlementProperties props) {
        this.retry = Retry.of("settlement", RetryConfig.custom()
                .maxAttempts(props.retry().maxAttempts())
                .intervalFunction(IntervalFunction.ofExponentialRandomBackoff(props.retry().initialBackoff(), 2.0, 0.2))
                .retryExceptions(SettlementUnavailableException.class)
                .build());
        SettlementProperties.CircuitBreaker cb = props.circuitBreaker();
        this.circuitBreaker = CircuitBreaker.of("settlement", CircuitBreakerConfig.custom()
                .slidingWindowType(cb.slidingWindowType())
                .slidingWindowSize(cb.slidingWindowSize())
                .failureRateThreshold(cb.failureRateThreshold())
                .minimumNumberOfCalls(cb.minimumNumberOfCalls())
                .waitDurationInOpenState(cb.waitDurationInOpenState())
                .recordExceptions(SettlementUnavailableException.class)
                .build());
    }

    /** An open circuit is not retried: CallNotPermittedException escapes the retry and is translated here. */
    @Override
    public <T> T protect(Supplier<T> call) {
        try {
            return Retry.decorateSupplier(retry, CircuitBreaker.decorateSupplier(circuitBreaker, call)).get();
        } catch (CallNotPermittedException e) {
            throw new SettlementUnavailableException("Settlement circuit open", e);
        }
    }

    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }
}
