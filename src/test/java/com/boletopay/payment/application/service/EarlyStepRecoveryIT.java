package com.boletopay.payment.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.boletopay.balance.application.port.in.ReserveBalanceUseCase;
import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.Trigger;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.IntegrationTest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestClient;

/**
 * RECEIVED and VALIDATED wait on in-house participants. A lost command or reply
 * (dead-lettered event, crash) must not strand the saga: the scheduler asks the
 * participant again once the step timeout passes.
 */
class EarlyStepRecoveryIT extends IntegrationTest {

  private static final long AMOUNT_HAPPY = 15_000;
  private static final Duration STEP_TIMEOUT = Duration.ofSeconds(30);

  @Autowired
  ReconcileSettlementsUseCase job;
  @Autowired
  SagaOrchestratorService orchestrator;
  @Autowired
  SagaRepository sagas;
  @Autowired
  ReserveBalanceUseCase reserve;
  @Autowired
  JdbcTemplate jdbc;

  private final RestClient http = RestClient.builder().baseUrl("http://localhost:" + PORT).build();

  @Test
  void startSchedulesStepTimeout() {
    poller.pause();
    UUID id = post(newAccount(100_000));

    Saga s = saga(id);
    assertThat(s.state()).isEqualTo(SagaState.RECEIVED);
    assertThat(s.nextAttemptAt()).isEqualTo(s.createdAt().plus(STEP_TIMEOUT));
  }

  @Test
  void enteringValidatedSchedulesStepTimeout() {
    poller.pause();
    UUID id = post(newAccount(100_000));

    orchestrator.apply(id, Trigger.BARCODE_VALIDATED);

    Saga s = saga(id);
    assertThat(s.state()).isEqualTo(SagaState.VALIDATED);
    assertThat(s.nextAttemptAt()).isEqualTo(s.updatedAt().plus(STEP_TIMEOUT));
  }

  @Test
  void lostValidationReplyIsAskedAgain() {
    UUID id = insert(SagaState.RECEIVED, newAccount(100_000), deadlineIn(Duration.ofMinutes(30)));

    runUntil(id, s -> s.state() != SagaState.RECEIVED);

    assertThat(saga(id).state()).isNotEqualTo(SagaState.REJECTED);
  }

  @Test
  void lostBalanceReservedIsAskedAgainAndDebitsOnce() {
    String acc = newAccount(100_000);
    poller.pause();
    UUID id = insert(SagaState.VALIDATED, acc, deadlineIn(Duration.ofMinutes(30)));
    // Balance reserved the funds, but its reply never reached the orchestrator.
    reserve.reserve(new SagaMessage.ReserveBalance(id, acc, AMOUNT_HAPPY));
    jdbc.update("DELETE FROM outbox WHERE saga_id = ? AND message_type = 'BalanceReserved'", id);
    poller.resume();

    runUntil(id, s -> s.state() != SagaState.VALIDATED);

    assertThat(saga(id).state()).isNotEqualTo(SagaState.REJECTED);
    assertThat(balanceOf(acc)).isEqualTo(100_000 - AMOUNT_HAPPY);
  }

  @Test
  void commandStillUnsentIsNotAppendedTwice() {
    poller.pause();
    UUID id = insert(SagaState.RECEIVED, newAccount(100_000), deadlineIn(Duration.ofMinutes(30)));

    runUntil(id, s -> outboxCount(id, "ValidateBarcode") == 1);
    clock.advance(STEP_TIMEOUT.plusSeconds(1));
    runUntil(id, s -> s.nextAttemptAt().isAfter(clock.instant().plus(STEP_TIMEOUT).minusSeconds(1)));

    assertThat(outboxCount(id, "ValidateBarcode")).isEqualTo(1);
  }

  @Test
  void receivedPastDeadlineIsRejectedWithoutReservation() {
    poller.pause();
    UUID id = insert(SagaState.RECEIVED, newAccount(100_000), deadlineIn(Duration.ofSeconds(-1)));

    runUntil(id, s -> s.state() == SagaState.REJECTED);

    assertThat(saga(id).reason()).isEqualTo("VALIDATION_ABANDONED");
    assertThat(outboxCount(id, "ValidateBarcode")).isZero();
    assertThat(outboxCount(id, "ReserveBalance")).isZero();
  }

  @Test
  void validatedPastDeadlineStillAsksBalance() {
    poller.pause();
    UUID id = insert(SagaState.VALIDATED, newAccount(100_000), deadlineIn(Duration.ofSeconds(-1)));

    runUntil(id, s -> outboxCount(id, "ReserveBalance") == 1);

    assertThat(saga(id).state()).isEqualTo(SagaState.VALIDATED);
  }

  private UUID post(String account) {
    JsonNode body = http.post().uri("/api/v1/payments").contentType(MediaType.APPLICATION_JSON)
        .header("Idempotency-Key", UUID.randomUUID().toString())
        .body(Map.of("code", DemoBoletos.HAPPY_150_00, "payerAccountId", account))
        .retrieve().body(JsonNode.class);
    return UUID.fromString(body.get("workflowId").asText());
  }

  /** A saga whose command or reply was lost: due now, nothing in the outbox. */
  private UUID insert(SagaState state, String account, Instant deadline) {
    UUID id = UUID.randomUUID();
    Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
    sagas.insert(new Saga(id, state, null, "TEST", DemoBoletos.HAPPY_150_00, AMOUNT_HAPPY, account, null, 0, 0,
        now.minusSeconds(1), deadline, now.minusSeconds(60), now.minusSeconds(60)));
    return id;
  }

  private Instant deadlineIn(Duration d) {
    return clock.instant().truncatedTo(ChronoUnit.MICROS).plus(d);
  }

  /**
   * Leftover sagas from other tests can fill a batch, so run passes until this
   * saga satisfies {@code done}.
   */
  private void runUntil(UUID id, java.util.function.Predicate<Saga> done) {
    await().atMost(Duration.ofSeconds(30)).until(() -> {
      job.runOnce();
      return done.test(saga(id));
    });
  }

  private int outboxCount(UUID id, String type) {
    return jdbc.queryForObject("SELECT count(*) FROM outbox WHERE saga_id = ? AND message_type = ?",
        Integer.class, id, type);
  }

  private Saga saga(UUID id) {
    return sagas.findById(id).orElseThrow();
  }
}
