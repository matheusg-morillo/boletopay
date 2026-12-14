package com.boletopay.config;

import com.boletopay.messaging.Topics;
import com.boletopay.messaging.UndecodableMessageException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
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
     * Undecodable payloads are dead-lettered immediately, without retries. Every other failure is retried with
     * exponential backoff (500ms, x2, max 10s between attempts, 2 minutes in total) and only then dead-lettered.
     * Retrying in place keeps per-saga ordering and survives short outages (for example a database restart);
     * dead-lettering is reserved for unprocessable input or a persistent bug.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        ExponentialBackOff backOff = new ExponentialBackOff(500, 2);
        backOff.setMaxInterval(10_000);
        backOff.setMaxElapsedTime(120_000);
        DefaultErrorHandler handler = new DefaultErrorHandler(
                new DeadLetterPublishingRecoverer(template, (r, e) -> new TopicPartition(Topics.DLQ, -1)), backOff);
        handler.addNotRetryableExceptions(UndecodableMessageException.class);
        return handler;
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(3).replicas(1).build();
    }
}
