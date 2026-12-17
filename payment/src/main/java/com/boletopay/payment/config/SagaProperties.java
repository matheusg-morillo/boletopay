package com.boletopay.payment.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("saga")
public record SagaProperties(
    @DefaultValue("30m") Duration settlementWindow,
    @DefaultValue("30s") Duration acceptTimeout,
    @DefaultValue("2s") Duration pollInterval,
    @DefaultValue("30s") Duration stepTimeout) {
}
