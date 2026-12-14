package com.boletopay.shared.infrastructure.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;

class OutboxDispatcherTest {

    @Test
    void brokerOutagesAndTimeoutsAreRetriable() {
        assertThat(OutboxDispatcher.isRetriable(new TimeoutException())).isTrue();
        assertThat(OutboxDispatcher.isRetriable(new org.apache.kafka.common.errors.TimeoutException("expired")))
                .isTrue();
        assertThat(OutboxDispatcher.isRetriable(new KafkaException("send failed", new NotLeaderOrFollowerException())))
                .isTrue();
    }

    @Test
    void unpublishableRecordsAreNotRetriableEvenWhenWrapped() {
        assertThat(OutboxDispatcher.isRetriable(new SerializationException())).isFalse();
        assertThat(OutboxDispatcher.isRetriable(new KafkaException("send failed", new RecordTooLargeException())))
                .isFalse();
        assertThat(OutboxDispatcher.isRetriable(new KafkaException("send failed", new InvalidTopicException("bad"))))
                .isFalse();
    }
}
