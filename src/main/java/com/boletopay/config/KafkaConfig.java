package com.boletopay.config;

import com.boletopay.messaging.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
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

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(3).replicas(1).build();
    }
}
