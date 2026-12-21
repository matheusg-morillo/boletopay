package com.boletopay.mockprovider;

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
        .defaultStatusHandler(status -> true, (req, res) -> {
        })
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

  private int post(RestClient c, String key, long cents) {
    return settle(c, key, cents).getStatusCode().value();
  }

  private String storedStatus(String key) {
    return jdbc.queryForObject("SELECT status FROM mock_settlement WHERE settlement_key = ?", String.class, key);
  }

  @Test
  void defaultAcceptsThenResolvesSettled() {
    String k = key();
    ResponseEntity<Map<String, String>> res = settle(client, k, 10_050);
    assertThat(res.getStatusCode().value()).isEqualTo(202);
    assertThat(res.getBody()).isNull();
    assertThat(query(k)).isEqualTo("IN_FLIGHT");
    clock.advance(Duration.ofSeconds(1));
    assertThat(query(k)).isEqualTo("SETTLED");
  }

  @Test
  void repeatPostOnKnownKeyIsAccepted() {
    String pending = key();
    assertThat(post(client, pending, 10_050)).isEqualTo(202);
    assertThat(post(client, pending, 10_050)).isEqualTo(202);
    assertThat(rows(pending)).isEqualTo(1);
    assertThat(storedStatus(pending)).isEqualTo("IN_FLIGHT");

    clock.advance(Duration.ofSeconds(1));
    assertThat(query(pending)).isEqualTo("SETTLED");
    mockSettlement.mode(MockSettlementMode.REJECT);
    assertThat(post(client, pending, 10_050)).isEqualTo(202);
    assertThat(storedStatus(pending)).isEqualTo("SETTLED");

    String cancelled = key();
    cancel(cancelled);
    assertThat(post(client, cancelled, 10_050)).isEqualTo(202);
    assertThat(storedStatus(cancelled)).isEqualTo("CANCELLED");
    assertThat(query(cancelled)).isEqualTo("REJECTED");
  }

  @Test
  void rejectModeResolvesRejected() {
    mockSettlement.mode(MockSettlementMode.REJECT);
    String k = key();
    assertThat(post(client, k, 10_050)).isEqualTo(202);
    assertThat(query(k)).isEqualTo("IN_FLIGHT");
    clock.advance(Duration.ofSeconds(1));
    assertThat(query(k)).isEqualTo("REJECTED");
  }

  @Test
  void loseResponseModeAcceptsThenHangs() {
    mockSettlement.mode(MockSettlementMode.LOSE_RESPONSE);
    String k = key();
    long start = System.nanoTime();
    assertThatThrownBy(() -> settle(shortClient, k, 10_050)).isInstanceOf(ResourceAccessException.class);
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(Duration.ofMillis(250));
    assertThat(storedStatus(k)).isEqualTo("IN_FLIGHT");
    clock.advance(Duration.ofSeconds(1));
    assertThat(query(k)).isEqualTo("SETTLED");
  }

  @Test
  void noResponseModeCommitsButAnswersNothing() {
    mockSettlement.mode(MockSettlementMode.NO_RESPONSE);
    String k = key();
    assertThatThrownBy(() -> settle(shortClient, k, 10_050)).isInstanceOf(ResourceAccessException.class);
    assertThat(storedStatus(k)).isEqualTo("IN_FLIGHT");
    clock.advance(Duration.ofSeconds(1));
    assertThatThrownBy(() -> shortClient.get().uri("/settlements/{k}", k).retrieve().body(Map.class))
        .isInstanceOf(ResourceAccessException.class);
    assertThatThrownBy(() -> shortClient.post().uri("/settlements/{k}/cancel", k).retrieve().body(Map.class))
        .isInstanceOf(ResourceAccessException.class);
    assertThat(storedStatus(k)).isEqualTo("SETTLED");
  }

  @Test
  void inFlightWithoutOutcomeNeverResolves() {
    String k = key();
    jdbc.update("INSERT INTO mock_settlement (settlement_key, status, accepted_at, updated_at)"
        + " VALUES (?, 'IN_FLIGHT', ?, now())", k, java.sql.Timestamp.from(clock.instant()));
    clock.advance(Duration.ofDays(30));
    assertThat(query(k)).isEqualTo("IN_FLIGHT");
    assertThat(cancel(k)).isEqualTo("IN_FLIGHT");
  }

  @Test
  void cancelResolvesDueRowFirst() {
    String k = key();
    post(client, k, 10_050);
    assertThat(cancel(k)).isEqualTo("IN_FLIGHT");
    clock.advance(Duration.ofSeconds(1));
    assertThat(cancel(k)).isEqualTo("ALREADY_SETTLED");
  }

  @Test
  void cancelOfUnknownKeyFencesLaterSettle() {
    String k = key();
    assertThat(cancel(k)).isEqualTo("CANCELLED");
    assertThat(post(client, k, 10_050)).isEqualTo(202);
    assertThat(query(k)).isEqualTo("REJECTED");
  }

  @Test
  void cancelOfSettledKeyIsAlreadySettled() {
    String k = key();
    settle(client, k, 10_050);
    clock.advance(Duration.ofSeconds(1));
    assertThat(cancel(k)).isEqualTo("ALREADY_SETTLED");
  }

  @Test
  void cancelOfRejectedKeyIsAlreadyRejected() {
    mockSettlement.mode(MockSettlementMode.REJECT);
    String k = key();
    settle(client, k, 10_050);
    clock.advance(Duration.ofSeconds(1));
    assertThat(cancel(k)).isEqualTo("ALREADY_REJECTED");
  }

  @Test
  void cancelOfInFlightKeyIsInFlight() {
    String k = key();
    jdbc.update("INSERT INTO mock_settlement (settlement_key, status, updated_at) VALUES (?, 'IN_FLIGHT', now())", k);
    assertThat(cancel(k)).isEqualTo("IN_FLIGHT");
  }

  @Test
  void rejectModeKeepsAnAlreadySettledKey() {
    mockSettlement.mode(MockSettlementMode.REJECT);
    String k = key();
    jdbc.update("INSERT INTO mock_settlement (settlement_key, status, updated_at) VALUES (?, 'SETTLED', now())", k);
    assertThat(post(client, k, 10_050)).isEqualTo(202);
    assertThat(storedStatus(k)).isEqualTo("SETTLED");
  }

  @Test
  void loseResponseModeStillHangsWhenRowExists() {
    mockSettlement.mode(MockSettlementMode.LOSE_RESPONSE);
    String k = key();
    assertThatThrownBy(() -> settle(shortClient, k, 10_050)).isInstanceOf(ResourceAccessException.class);
    assertThatThrownBy(() -> settle(shortClient, k, 10_050)).isInstanceOf(ResourceAccessException.class);
    clock.advance(Duration.ofSeconds(1));
    assertThat(query(k)).isEqualTo("SETTLED");
  }
}
