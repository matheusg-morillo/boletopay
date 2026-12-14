package com.boletopay.shared.infrastructure.outbox;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("outbox")
public record OutboxProperties(
        @DefaultValue("200ms") Duration pollInterval,
        @DefaultValue("5s") Duration sendTimeout,
        @DefaultValue("10") int maxAttempts,
        @DefaultValue("100") int batchSize) {}
