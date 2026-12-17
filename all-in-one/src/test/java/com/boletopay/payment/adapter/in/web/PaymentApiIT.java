package com.boletopay.payment.adapter.in.web;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.support.BoletoTestFactory;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.IntegrationTest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestClient;

class PaymentApiIT extends IntegrationTest {

  @Autowired
  JdbcTemplate jdbc;
  @Autowired
  com.boletopay.payment.domain.boleto.BoletoParser parser;

  private final RestClient http = RestClient.builder()
      .baseUrl("http://localhost:" + PORT)
      .defaultStatusHandler(HttpStatusCode::isError, (req, res) -> {
      })
      .build();

  record Reply(int status, JsonNode body) {
  }

  private Reply post(String key, String code, String account) {
    var spec = http.post().uri("/api/v1/payments").contentType(MediaType.APPLICATION_JSON);
    if (key != null) {
      spec = spec.header("Idempotency-Key", key);
    }
    var res = spec.body(Map.of("code", code, "payerAccountId", account)).retrieve().toEntity(JsonNode.class);
    return new Reply(res.getStatusCode().value(), res.getBody());
  }

  private Reply status(String workflowId) {
    var res = http.get().uri("/api/v1/payments/status?workflowId={id}", workflowId).retrieve().toEntity(JsonNode.class);
    return new Reply(res.getStatusCode().value(), res.getBody());
  }

  private static String key() {
    return UUID.randomUUID().toString();
  }

  @Test
  void balanceDownAnswers503AndStoresNothing() {
    String key = key();
    String acc = newAccount(100_000);
    accountFaults.unavailable.set(true);

    Reply down = post(key, DemoBoletos.HAPPY_150_00, acc);

    assertThat(down.status()).isEqualTo(503);
    assertThat(down.body().get("reason").asText()).isEqualTo("BALANCE_UNAVAILABLE");
    assertThat(jdbc.queryForObject("SELECT count(*) FROM idempotency_key WHERE key = ?", Integer.class, key))
        .isZero();

    accountFaults.unavailable.set(false);
    assertThat(post(key, DemoBoletos.HAPPY_150_00, acc).status()).isEqualTo(202);
  }

  @Test
  void createsSagaAndReturns202() {
    Reply r = post(key(), DemoBoletos.HAPPY_150_00, newAccount(100_000));
    assertThat(r.status()).isEqualTo(202);
    UUID id = UUID.fromString(r.body().get("workflowId").asText());
    assertThat(r.body().get("status").asText()).isEqualTo("RECEIVED");
    assertThat(jdbc.queryForObject("SELECT count(*) FROM saga WHERE id = ?", Integer.class, id)).isEqualTo(1);
    assertThat(jdbc.queryForObject(
        "SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = 'ValidateBarcode'",
        Integer.class, id)).isEqualTo(1);
  }

  @Test
  void replaySameKeySameBodyReturns200SameWorkflow() {
    String key = key();
    String acc = newAccount(100_000);
    Reply first = post(key, DemoBoletos.HAPPY_150_00, acc);
    Reply second = post(key, DemoBoletos.HAPPY_150_00, acc);
    assertThat(first.status()).isEqualTo(202);
    assertThat(second.status()).isEqualTo(200);
    assertThat(second.body().get("workflowId").asText()).isEqualTo(first.body().get("workflowId").asText());
  }

  @Test
  void replaySameKeyDifferentBodyReturns409() {
    String key = key();
    post(key, DemoBoletos.HAPPY_150_00, newAccount(100_000));
    Reply r = post(key, DemoBoletos.HAPPY_150_00, newAccount(100_000));
    assertThat(r.status()).isEqualTo(409);
    assertThat(r.body().get("reason").asText()).isEqualTo("IDEMPOTENCY_KEY_REUSED");
  }

  @Test
  void concurrentIdenticalRequestsCreateExactlyOneSaga() throws Exception {
    String key = key();
    String acc = newAccount(100_000);
    int n = 10;
    CountDownLatch go = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(n);
    try {
      List<Future<Reply>> futures = new ArrayList<>();
      for (int i = 0; i < n; i++) {
        futures.add(pool.submit(() -> {
          go.await();
          return post(key, DemoBoletos.HAPPY_150_00, acc);
        }));
      }
      go.countDown();
      Set<String> ids = new HashSet<>();
      int created = 0;
      for (Future<Reply> f : futures) {
        Reply r = f.get();
        assertThat(r.status()).isIn(200, 202);
        ids.add(r.body().get("workflowId").asText());
        if (r.status() == 202) {
          created++;
        }
      }
      assertThat(ids).hasSize(1);
      assertThat(created).isEqualTo(1);
      assertThat(jdbc.queryForObject("SELECT count(*) FROM saga WHERE id = ?", Integer.class,
          UUID.fromString(ids.iterator().next()))).isEqualTo(1);
      assertThat(jdbc.queryForObject("SELECT count(*) FROM idempotency_key WHERE key = ?", Integer.class, key))
          .isEqualTo(1);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void missingOrBlankIdempotencyKeyReturns400() {
    String acc = newAccount(100_000);
    for (String k : new String[] { null, "", "   " }) {
      Reply r = post(k, DemoBoletos.HAPPY_150_00, acc);
      assertThat(r.status()).isEqualTo(400);
      assertThat(r.body().get("reason").asText()).isEqualTo("MISSING_IDEMPOTENCY_KEY");
    }
  }

  @Test
  void unknownAccountReturns422() {
    Reply r = post(key(), DemoBoletos.HAPPY_150_00, "ACC-DOES-NOT-EXIST");
    assertThat(r.status()).isEqualTo(422);
    assertThat(r.body().get("reason").asText()).isEqualTo("UNKNOWN_ACCOUNT");
  }

  @Test
  void zeroAmountReturns422() {
    Reply r = post(key(), BoletoTestFactory.bankTituloLinha("341", 0, 0), newAccount(100_000));
    assertThat(r.status()).isEqualTo(422);
    assertThat(r.body().get("reason").asText()).isEqualTo("ZERO_AMOUNT");
  }

  @Test
  void referenceQuantityReturns422AmountNotMonetary() {
    Reply r = post(key(), BoletoTestFactory.arrecadacaoLinha('2', '7', 12345), newAccount(100_000));
    assertThat(r.status()).isEqualTo(422);
    assertThat(r.body().get("reason").asText()).isEqualTo("AMOUNT_NOT_MONETARY");
  }

  @Test
  void invalidBoletoReturns422WithReason() {
    String bad = DemoBoletos.HAPPY_150_00.substring(0, 46) + "1";
    Reply r = post(key(), bad, newAccount(100_000));
    assertThat(r.status()).isEqualTo(422);
    assertThat(r.body().get("reason").asText()).isNotBlank().isNotEqualTo("UNKNOWN_ACCOUNT");
  }

  @Test
  void statusOfUnknownWorkflowIs404AndMalformedIs400() {
    Reply unknown = status(UUID.randomUUID().toString());
    assertThat(unknown.status()).isEqualTo(404);
    assertThat(unknown.body().get("reason").asText()).isEqualTo("WORKFLOW_NOT_FOUND");
    Reply bad = status("not-a-uuid");
    assertThat(bad.status()).isEqualTo(400);
    assertThat(bad.body().get("reason").asText()).isEqualTo("INVALID_WORKFLOW_ID");
    Reply lenient = status("1-1-1-1-1");
    assertThat(lenient.status()).isEqualTo(400);
    assertThat(lenient.body().get("reason").asText()).isEqualTo("INVALID_WORKFLOW_ID");
  }

  @Test
  void insufficientFundsShowsNoReservation() {
    Reply created = post(key(), DemoBoletos.HAPPY_150_00, newAccount(100));
    String id = created.body().get("workflowId").asText();
    org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(30)).untilAsserted(
        () -> assertThat(status(id).body().get("status").asText()).isEqualTo("REJECTED"));
    JsonNode b = status(id).body();
    assertThat(b.get("reason").asText()).isEqualTo("INSUFFICIENT_FUNDS");
    assertThat(b.get("reservation").isNull()).isTrue();
  }

  @Test
  void statusShowsHistoryAndDeadline() {
    Reply created = post(key(), DemoBoletos.HAPPY_150_00, newAccount(100_000));
    Reply r = status(created.body().get("workflowId").asText());
    assertThat(r.status()).isEqualTo(200);
    JsonNode b = r.body();
    assertThat(b.get("status").asText()).isEqualTo("RECEIVED");
    assertThat(b.get("step").asText()).isEqualTo("START");
    assertThat(b.get("reservation").isNull()).isTrue();
    assertThat(b.get("attempts").asInt()).isZero();
    JsonNode first = b.get("history").get(0);
    assertThat(first.get("to").asText()).isEqualTo("RECEIVED");
    assertThat(first.get("from").isNull()).isTrue();
    assertThat(first.get("trigger").asText()).isEqualTo("START");
    Instant at = Instant.parse(first.get("at").asText());
    Instant deadline = Instant.parse(b.get("deadline").asText());
    assertThat(Duration.between(at, deadline)).isEqualTo(Duration.ofMinutes(30));
  }

  @Test
  void blankBodyFieldReturns400InvalidRequestBody() {
    Reply r = post(key(), DemoBoletos.HAPPY_150_00, " ");
    assertThat(r.status()).isEqualTo(400);
    assertThat(r.body().get("reason").asText()).isEqualTo("INVALID_REQUEST_BODY");
  }

  @Test
  void accountIdWithSlashReturns400InvalidRequestBody() {
    Reply r = post(key(), DemoBoletos.HAPPY_150_00, "ACC/001");
    assertThat(r.status()).isEqualTo(400);
    assertThat(r.body().get("reason").asText()).isEqualTo("INVALID_REQUEST_BODY");
  }

  @Test
  void overlongAccountIdReturns400InvalidRequestBody() {
    Reply r = post(key(), DemoBoletos.HAPPY_150_00, "ACC-" + "9".repeat(4_096));
    assertThat(r.status()).isEqualTo(400);
    assertThat(r.body().get("reason").asText()).isEqualTo("INVALID_REQUEST_BODY");
  }

  @Test
  void missingJsonBodyReturns400InvalidRequestBody() {
    var res = http.post().uri("/api/v1/payments").contentType(MediaType.APPLICATION_JSON)
        .header("Idempotency-Key", key()).retrieve().toEntity(JsonNode.class);
    assertThat(res.getStatusCode().value()).isEqualTo(400);
    assertThat(res.getBody().get("reason").asText()).isEqualTo("INVALID_REQUEST_BODY");
  }

  @Test
  void linhaAndBarcodeOfSameBoletoReplayAsSameRequest() {
    String key = key();
    String acc = newAccount(100_000);
    Reply first = post(key, DemoBoletos.HAPPY_150_00, acc);
    Reply second = post(key, parser.parse(DemoBoletos.HAPPY_150_00).barcode(), acc);
    assertThat(first.status()).isEqualTo(202);
    assertThat(second.status()).isEqualTo(200);
    assertThat(second.body().get("workflowId").asText()).isEqualTo(first.body().get("workflowId").asText());
  }
}
