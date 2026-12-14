package com.boletopay.settlement.mock;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.boletopay.support.IntegrationTest;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import static org.awaitility.Awaitility.await;

class MockSettlementIT extends IntegrationTest {

    private static final String BASE = "http://localhost:" + PORT + "/mock-settlement";

    @Autowired
    private JdbcTemplate jdbc;

    private final RestClient client = build(Duration.ofSeconds(10));
    private final RestClient shortClient = build(Duration.ofMillis(300));

    private static RestClient build(Duration readTimeout) {
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(HttpClient.newHttpClient());
        factory.setReadTimeout(readTimeout);
        return RestClient.builder().baseUrl(BASE).requestFactory(factory)
                .defaultStatusHandler(status -> true, (req, res) -> { })
                .build();
    }

    private static String key() {
        return "stl-" + UUID.randomUUID();
    }

    @SuppressWarnings("unchecked")
    private ResponseEntity<Map<String, String>> settle(RestClient c, String key, long cents) {
        return (ResponseEntity<Map<String, String>>) (ResponseEntity<?>) c.post().uri("/settlements/{k}", key)
                .body(Map.of("amountCents", cents)).retrieve().toEntity(Map.class);
    }

    private String query(String key) {
        return (String) client.get().uri("/settlements/{k}", key).retrieve().body(Map.class).get("status");
    }

    private String cancel(String key) {
        return (String) client.post().uri("/settlements/{k}/cancel", key).retrieve().body(Map.class).get("status");
    }

    private int rows(String key) {
        return jdbc.queryForObject("SELECT count(*) FROM mock_settlement WHERE settlement_key = ?", Integer.class, key);
    }

    @Test
    void defaultSettlesAndDedupesOnKey() {
        String k = key();
        assertThat(settle(client, k, 10_050).getBody()).containsEntry("status", "SETTLED");
        assertThat(settle(client, k, 10_050).getBody()).containsEntry("status", "SETTLED");
        assertThat(rows(k)).isEqualTo(1);
        assertThat(query(k)).isEqualTo("SETTLED");
    }

    @Test
    void amount66Rejects() {
        String k = key();
        assertThat(settle(client, k, 10_066).getBody()).containsEntry("status", "REJECTED");
        assertThat(query(k)).isEqualTo("REJECTED");
    }

    @Test
    void amount77RecordsSettledButAnswersAfterTimeout() {
        String k = key();
        assertThatThrownBy(() -> settle(shortClient, k, 10_077)).isInstanceOf(ResourceAccessException.class);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(query(k)).isEqualTo("SETTLED"));
    }

    @Test
    void amount88DropsUntilQueried() {
        String k = key();
        assertThatThrownBy(() -> settle(shortClient, k, 10_088)).isInstanceOf(ResourceAccessException.class);
        assertThat(query(k)).isEqualTo("NEVER_SEEN");
        assertThat(rows(k)).isZero();
        assertThat(settle(client, k, 10_088).getBody()).containsEntry("status", "SETTLED");
    }

    @Test
    void amount99FailsTwiceThenSettles() {
        String k = key();
        assertThat(settle(client, k, 10_099).getStatusCode().value()).isEqualTo(503);
        assertThat(settle(client, k, 10_099).getStatusCode().value()).isEqualTo(503);
        ResponseEntity<Map<String, String>> third = settle(client, k, 10_099);
        assertThat(third.getStatusCode().value()).isEqualTo(200);
        assertThat(third.getBody()).containsEntry("status", "SETTLED");
    }

    @Test
    void cancelOfUnknownKeyFencesLaterSettle() {
        String k = key();
        assertThat(cancel(k)).isEqualTo("CANCELLED");
        assertThat(settle(client, k, 10_050).getBody()).containsEntry("status", "REJECTED");
        assertThat(query(k)).isEqualTo("REJECTED");
    }

    @Test
    void cancelOfSettledKeyIsAlreadySettled() {
        String k = key();
        settle(client, k, 10_050);
        assertThat(cancel(k)).isEqualTo("ALREADY_SETTLED");
    }

    @Test
    void cancelOfRejectedKeyIsAlreadyRejected() {
        String k = key();
        settle(client, k, 10_066);
        assertThat(cancel(k)).isEqualTo("ALREADY_REJECTED");
    }

    @Test
    void cancelOfInFlightKeyIsInFlight() {
        String k = key();
        jdbc.update("INSERT INTO mock_settlement (settlement_key, status, updated_at) VALUES (?, 'IN_FLIGHT', now())", k);
        assertThat(cancel(k)).isEqualTo("IN_FLIGHT");
    }

    @Test
    void amount88AfterCancelIsRejectedWithoutHang() {
        String k = key();
        cancel(k);
        assertThat(settle(shortClient, k, 10_088).getBody()).containsEntry("status", "REJECTED");
    }

    @Test
    void amount66OnSettledKeyReturnsSettled() {
        String k = key();
        jdbc.update("INSERT INTO mock_settlement (settlement_key, status, updated_at) VALUES (?, 'SETTLED', now())", k);
        assertThat(settle(client, k, 10_066).getBody()).containsEntry("status", "SETTLED");
    }

    @Test
    void amount99AfterCancelIsRejectedImmediately() {
        String k = key();
        cancel(k);
        ResponseEntity<Map<String, String>> first = settle(client, k, 10_099);
        assertThat(first.getStatusCode().value()).isEqualTo(200);
        assertThat(first.getBody()).containsEntry("status", "REJECTED");
    }

    @Test
    void amount77StillHangsWhenRowExists() {
        String k = key();
        assertThatThrownBy(() -> settle(shortClient, k, 10_077)).isInstanceOf(ResourceAccessException.class);
        assertThatThrownBy(() -> settle(shortClient, k, 10_077)).isInstanceOf(ResourceAccessException.class);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(query(k)).isEqualTo("SETTLED"));
    }
}
