package com.boletopay.saga;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("saga")
public record SagaProperties(@DefaultValue("30m") Duration settlementWindow) {}
