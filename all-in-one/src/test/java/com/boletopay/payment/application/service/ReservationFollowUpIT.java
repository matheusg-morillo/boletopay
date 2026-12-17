package com.boletopay.payment.application.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.boletopay.balance.application.port.in.CaptureReservationUseCase;
import com.boletopay.balance.application.port.in.ReserveBalanceUseCase;
import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.TransitionRecord;
import com.boletopay.payment.domain.saga.Trigger;
import com.boletopay.shared.messaging.SagaMessage;
import com.boletopay.support.DemoBoletos;
import com.boletopay.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * A terminal saga that committed CaptureReservation or ReleaseReservation keeps
 * a schedule until balance confirms the outcome, so a lost command or reply
 * cannot leave the funds held.
 */
class ReservationFollowUpIT extends IntegrationTest {

  private static final long AMOUNT = 15_000;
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
  CaptureReservationUseCase capture;
  @Autowired
  JdbcTemplate jdbc;

  @Test
  void doneSchedulesCaptureFollowUp() {
    poller.pause();
    UUID id = sentWithFundsHeld(newAccount(100_000));

    orchestrator.apply(id, Trigger.SETTLEMENT_CONFIRMED);

    Saga s = saga(id);
    assertThat(s.state()).isEqualTo(SagaState.DONE);
    assertThat(s.nextAttemptAt()).isEqualTo(s.updatedAt().plus(STEP_TIMEOUT));
  }

  @Test
  void rejectionWithoutFundsHasNoFollowUp() {
    poller.pause();
    UUID id = insert(SagaState.RECEIVED, newAccount(100_000));

    orchestrator.apply(id, Trigger.BARCODE_INVALID);

    assertThat(saga(id).state()).isEqualTo(SagaState.REJECTED);
    assertThat(saga(id).nextAttemptAt()).isNull();
  }

  @Test
  void lostCaptureIsResent() {
    String acc = newAccount(100_000);
    poller.pause();
    UUID id = sentWithFundsHeld(acc);
    orchestrator.apply(id, Trigger.SETTLEMENT_CONFIRMED);
    loseOutbox(id, "CaptureReservation");
    poller.resume();
    clock.advance(STEP_TIMEOUT.plusSeconds(1));

    runUntil(id, s -> s.nextAttemptAt() == null);

    assertThat(reservationStatus(id)).isEqualTo("CAPTURED");
    assertThat(balanceOf(acc)).isEqualTo(100_000 - AMOUNT);
  }

  @Test
  void lostReleaseIsResent() {
    String acc = newAccount(100_000);
    poller.pause();
    UUID id = sentWithFundsHeld(acc);
    orchestrator.apply(id, Trigger.SETTLEMENT_REJECTED);
    loseOutbox(id, "ReleaseReservation");
    poller.resume();
    clock.advance(STEP_TIMEOUT.plusSeconds(1));

    runUntil(id, s -> s.nextAttemptAt() == null);

    assertThat(reservationStatus(id)).isEqualTo("RELEASED");
    assertThat(balanceOf(acc)).isEqualTo(100_000);
  }

  @Test
  void lostCapturedReplyIsRepeatedByBalance() {
    String acc = newAccount(100_000);
    poller.pause();
    UUID id = sentWithFundsHeld(acc);
    orchestrator.apply(id, Trigger.SETTLEMENT_CONFIRMED);
    capture.capture(new SagaMessage.CaptureReservation(id));
    // Balance captured, but neither the command nor its reply reach Kafka.
    loseOutbox(id, "CaptureReservation");
    loseOutbox(id, "ReservationCaptured");
    poller.resume();
    clock.advance(STEP_TIMEOUT.plusSeconds(1));

    runUntil(id, s -> s.nextAttemptAt() == null);

    assertThat(balanceOf(acc)).isEqualTo(100_000 - AMOUNT);
  }

  @Test
  void duplicateOutcomeIsRecordedOnce() {
    poller.pause();
    UUID id = sentWithFundsHeld(newAccount(100_000));
    orchestrator.apply(id, Trigger.SETTLEMENT_CONFIRMED);

    orchestrator.handle(new SagaMessage.ReservationCaptured(id));
    orchestrator.handle(new SagaMessage.ReservationCaptured(id));

    assertThat(sagas.history(id)).extracting(TransitionRecord::trigger)
        .containsOnlyOnce("ReservationCaptured");
    assertThat(saga(id).nextAttemptAt()).isNull();
  }

  /** A SETTLEMENT_SENT saga whose funds balance holds. Poller must be paused. */
  private UUID sentWithFundsHeld(String account) {
    UUID id = insert(SagaState.SETTLEMENT_SENT, account);
    reserve.reserve(new SagaMessage.ReserveBalance(id, account, AMOUNT));
    loseOutbox(id, "BalanceReserved");
    return id;
  }

  private UUID insert(SagaState state, String account) {
    UUID id = UUID.randomUUID();
    Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
    sagas.insert(new Saga(id, state, null, "TEST", DemoBoletos.HAPPY_150_00, AMOUNT, account, "stl-" + id, 0, 0,
        now.plusSeconds(2), now.plusSeconds(1800), now.minusSeconds(60), now.minusSeconds(60)));
    return id;
  }

  private void loseOutbox(UUID id, String type) {
    jdbc.update("DELETE FROM outbox WHERE saga_id = ? AND message_type = ?", id, type);
  }

  /**
   * Leftover sagas from other tests can fill a batch, so run passes until this
   * saga satisfies {@code done}.
   */
  private void runUntil(UUID id, Predicate<Saga> done) {
    await().atMost(Duration.ofSeconds(30)).until(() -> {
      job.runOnce();
      return done.test(saga(id));
    });
  }

  private String reservationStatus(UUID id) {
    return jdbc.queryForObject("SELECT status FROM reservation WHERE saga_id = ?", String.class, id);
  }

  private Saga saga(UUID id) {
    return sagas.findById(id).orElseThrow();
  }
}
