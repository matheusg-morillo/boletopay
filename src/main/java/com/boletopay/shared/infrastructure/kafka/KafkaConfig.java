package com.boletopay.shared.infrastructure.kafka;

import com.boletopay.shared.messaging.Topics;
import com.boletopay.shared.infrastructure.kafka.UndecodableMessageException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {
    @Bean
    NewTopic paymentCommandsTopic() {
        return topic(Topics.PAYMENT_COMMANDS);
    }

    @Bean
    NewTopic settlementCommandsTopic() {
        return topic(Topics.SETTLEMENT_COMMANDS);
    }

    @Bean
    NewTopic paymentEventsTopic() {
        return topic(Topics.PAYMENT_EVENTS);
    }

    @Bean
    NewTopic paymentDlqTopic() {
        return topic(Topics.DLQ);
    }

    /**
     * Undecodable payloads are dead-lettered immediately, without retries. A transient database failure (Postgres
     * down or unreachable, pool exhausted, query timeout) is retried in place without a time limit (500ms, x2, max
     * 10s between attempts): the offset is not committed, so the message is processed once Postgres is back.
     * Every other failure is retried with the same backoff for 2 minutes in total and only then dead-lettered.
     * Retrying in place keeps per-saga ordering; dead-lettering is reserved for unprocessable input or a
     * persistent bug.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        DefaultErrorHandler handler = new DefaultErrorHandler(
                new DeadLetterPublishingRecoverer(template, (r, e) -> new TopicPartition(Topics.DLQ, -1)),
                backOffFor(null));
        handler.setBackOffFunction((record, e) -> backOffFor(e));
        handler.addNotRetryableExceptions(UndecodableMessageException.class);
        return handler;
    }

    static BackOff backOffFor(Exception failure) {
        ExponentialBackOff backOff = new ExponentialBackOff(500, 2);
        backOff.setMaxInterval(10_000);
        backOff.setMaxElapsedTime(isTransientDatabaseFailure(failure) ? Long.MAX_VALUE : 120_000);
        return backOff;
    }

    static boolean isTransientDatabaseFailure(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof TransientDataAccessException
                    || t instanceof DataAccessResourceFailureException
                    || t instanceof CannotCreateTransactionException) {
                return true;
            }
        }
        return false;
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(3).replicas(1).build();
    }
}
