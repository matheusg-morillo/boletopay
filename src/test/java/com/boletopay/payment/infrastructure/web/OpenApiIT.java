package com.boletopay.payment.infrastructure.web;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.support.IntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestClient;

class OpenApiIT extends IntegrationTest {

    @Test
    void documentsTheThreeEndpoints() {
        String docs = RestClient.create("http://localhost:" + PORT).get().uri("/v3/api-docs")
                .retrieve().body(String.class);
        assertThat(docs)
                .contains("/api/v1/boletos", "/api/v1/payments", "/api/v1/payments/status")
                .doesNotContain("/mock-settlement")
                .doesNotContain("/test/header");
    }
}
