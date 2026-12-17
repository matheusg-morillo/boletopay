package com.boletopay.mockprovider;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("mock-settlement")
public record MockSettlementProperties(@DefaultValue("5s") Duration hang, @DefaultValue("2s") Duration resolveAfter) {
}
