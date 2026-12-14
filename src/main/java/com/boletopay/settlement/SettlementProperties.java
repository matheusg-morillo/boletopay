package com.boletopay.settlement;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("settlement")
public record SettlementProperties(
        @DefaultValue("http://localhost:8080/mock-settlement") String baseUrl,
        @DefaultValue("2s") Duration timeout,
        @DefaultValue Retry retry) {

    public record Retry(@DefaultValue("3") int maxAttempts, @DefaultValue("500ms") Duration initialBackoff) {}
}
