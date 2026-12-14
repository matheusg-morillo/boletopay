package com.boletopay.shared.infrastructure.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLTransientConnectionException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;

class KafkaConfigTest {

    /** Sum of the intervals the handler would wait before giving up, capped to keep the loop finite. */
    private static long totalWaitMillis(BackOff backOff, int maxSteps) {
        BackOffExecution exec = backOff.start();
        long total = 0;
        for (int i = 0; i < maxSteps; i++) {
            long next = exec.nextBackOff();
            if (next == BackOffExecution.STOP) {
                return total;
            }
            assertThat(next).isLessThanOrEqualTo(10_000);
            total += next;
        }
        return -1; // never stopped
    }

    private static Exception wrapped(Throwable cause) {
        return new ListenerExecutionFailedException("listener failed", cause);
    }

    @Test
    void transientDatabaseFailuresRetryWithoutTimeLimit() {
        Exception[] failures = {
            wrapped(new CannotGetJdbcConnectionException("pool exhausted", new SQLTransientConnectionException())),
            wrapped(new CannotCreateTransactionException("db down")),
            wrapped(new DataAccessResourceFailureException("connection refused")),
            wrapped(new QueryTimeoutException("timeout")),
            wrapped(new RuntimeException("wrapper", new CannotCreateTransactionException("db down"))),
        };
        for (Exception e : failures) {
            assertThat(totalWaitMillis(KafkaConfig.backOffFor(e), 10_000)).as(e.getCause().toString()).isEqualTo(-1);
        }
    }

    @Test
    void otherFailuresStopAfterAboutTwoMinutes() {
        long waited = totalWaitMillis(KafkaConfig.backOffFor(wrapped(new IllegalStateException("bug"))), 10_000);
        assertThat(waited).isBetween(120_000L, 130_000L);
    }
}
