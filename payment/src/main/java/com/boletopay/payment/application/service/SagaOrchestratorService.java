package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.PaymentRejectedException;
import com.boletopay.payment.application.port.in.PaymentRejection;
import com.boletopay.payment.application.port.in.SagaOrchestratorUseCase;
import com.boletopay.payment.application.port.out.IdempotencyRepository;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.boleto.ParsedBoleto;
import com.boletopay.payment.domain.saga.Effect;
import com.boletopay.payment.domain.saga.Saga;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.payment.domain.saga.Transition;
import com.boletopay.payment.domain.saga.TransitionTable;
import com.boletopay.payment.domain.saga.Trigger;
import com.boletopay.shared.application.port.out.EventPublisher;
import com.boletopay.shared.messaging.SagaMessage;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

/**
 * The only writer of {@code saga} and {@code saga_transition}. Built in
 * {@code PaymentConfig}. Each public method is a
 * transaction boundary, so callers in other classes must go through the
 * injected bean (the Spring proxy).
 * <p>
 * Only {@link #handle} is an inbound port. {@link #start}, {@link #apply},
 * {@link #followUp} and
 * {@link #recordInconclusive} are the saga engine shared by the payment use
 * cases, which depend on this class
 * directly.
 */
public class SagaOrchestratorService implements SagaOrchestratorUseCase {

  public record StartResult(UUID workflowId, boolean created) {
  }

  private static final Logger log = LoggerFactory.getLogger(SagaOrchestratorService.class);

  private final SagaRepository sagas;
  private final IdempotencyRepository idempotency;
  private final EventPublisher outbox;
  private final Duration settlementWindow;
  private final Duration acceptTimeout;
  private final Duration pollInterval;
  private final Duration stepTimeout;
  private final Clock clock;

  /**
   * @param acceptTimeout how long a saga stays in {@code RESERVED_BALANCE}
   *                      waiting for settlement to accept the
   *                      payment before reconciliation times it out to
   *                      {@code SETTLEMENT_UNKNOWN}
   * @param pollInterval  how often a {@code SETTLEMENT_SENT} saga is asked for
   *                      its outcome
   * @param stepTimeout   how long a saga waits in {@code RECEIVED} or
   *                      {@code VALIDATED} for the participant's reply before
   *                      the scheduler sends the command again
   */
  public SagaOrchestratorService(SagaRepository sagas, IdempotencyRepository idempotency, EventPublisher outbox,
      Duration settlementWindow, Duration acceptTimeout, Duration pollInterval, Duration stepTimeout,
      Clock clock) {
    this.sagas = sagas;
    this.idempotency = idempotency;
    this.outbox = outbox;
    this.settlementWindow = settlementWindow;
    this.acceptTimeout = acceptTimeout;
    this.pollInterval = pollInterval;
    this.stepTimeout = stepTimeout;
    this.clock = clock;
  }

  @Transactional
  public StartResult start(String idempotencyKey, String payerAccountId, ParsedBoleto boleto) {
    String hash = hash(boleto.barcode() + "|" + payerAccountId);
    UUID id = UUID.randomUUID();
    if (!idempotency.insertIfAbsent(idempotencyKey, hash, id)) {
      var existing = idempotency.find(idempotencyKey).orElseThrow();
      if (!existing.requestHash().equals(hash)) {
        throw new PaymentRejectedException(PaymentRejection.IDEMPOTENCY_KEY_REUSED);
      }
      return new StartResult(existing.sagaId(), false);
    }
    Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
    sagas.insert(new Saga(id, SagaState.RECEIVED, null, "START", boleto.barcode(), boleto.amountCents(),
        payerAccountId, null, 0, 0, now.plus(stepTimeout), now.plus(settlementWindow), now, now));
    sagas.recordTransition(id, null, SagaState.RECEIVED, "START", now);
    outbox.append(new SagaMessage.ValidateBarcode(id, boleto.barcode()));
    return new StartResult(id, true);
  }

  @Transactional
  public void apply(UUID sagaId, Trigger trigger) {
    Optional<Saga> locked = sagas.lockById(sagaId);

    if (locked.isEmpty()) {
      log.info("Ignoring {} for unknown saga {}", trigger, sagaId);
      return;
    }

    Saga saga = locked.get();
    Optional<Transition> next = TransitionTable.next(saga.state(), trigger);

    if (next.isEmpty()) {
      log.info("Ignoring illegal transition sagaId={} state={} trigger={}", sagaId, saga.state(), trigger);
      return;
    }

    Transition t = next.get();
    Instant now = now();

    SagaState from = saga.state();
    SagaState to = t.to();

    sagas.recordTransition(sagaId, from, to, trigger.name(), now);

    String key = saga.settlementKey();
    int attempts = saga.attempts();
    int resendCount = saga.resendCount();

    Instant nextAttemptAt = saga.nextAttemptAt();

    if (t.effect() == Effect.RESERVE_BALANCE) {
      nextAttemptAt = now.plus(stepTimeout);
    }

    if (t.effect() == Effect.CAPTURE_RESERVATION || t.effect() == Effect.RELEASE_RESERVATION) {
      // Terminal, but balance has yet to confirm: the scheduler resends until it
      // does.
      nextAttemptAt = now.plus(stepTimeout);
    } else if (to.terminal()) {
      nextAttemptAt = null;
    }

    if (t.effect() == Effect.SETTLE_PAYMENT) {
      // First send or resend: settlement gets acceptTimeout to accept before
      // reconciliation times it out.
      if (key == null) {
        key = "stl-" + sagaId;
      }
      nextAttemptAt = now.plus(acceptTimeout);
    }

    if (trigger == Trigger.SETTLEMENT_ACCEPTED) {
      nextAttemptAt = now.plus(pollInterval);
      attempts = 0;
    }

    if (trigger == Trigger.SETTLEMENT_NOT_SEEN) {
      resendCount++;
    }

    if (to == SagaState.SETTLEMENT_UNKNOWN) {
      // Settlement gave up on the call or never answered: reconciliation asks on its
      // next run.
      nextAttemptAt = now;
      attempts = 0;
    }

    Saga updated = new Saga(sagaId, to, t.reason(), trigger.name(), saga.barcode(), saga.amountCents(),
        saga.payerAccountId(), key, attempts, resendCount, nextAttemptAt, saga.deadlineAt(),
        saga.createdAt(), now);
    sagas.update(updated);
    runEffect(updated, t.effect());
  }

  private void runEffect(Saga saga, Effect effect) {
    if (effect == null) {
      return;
    }
    UUID id = saga.id();
    switch (effect) {
      case VALIDATE_BARCODE -> outbox.append(new SagaMessage.ValidateBarcode(id, saga.barcode()));
      case RESERVE_BALANCE ->
        outbox.append(new SagaMessage.ReserveBalance(id, saga.payerAccountId(), saga.amountCents()));
      case SETTLE_PAYMENT -> {
        if (!outbox.hasUnsent(id, "SettlePayment")) {
          outbox.append(new SagaMessage.SettlePayment(id, saga.settlementKey(), saga.amountCents()));
        }
      }
      case CAPTURE_RESERVATION -> outbox.append(new SagaMessage.CaptureReservation(id));
      case RELEASE_RESERVATION -> outbox.append(new SagaMessage.ReleaseReservation(id));
    }
  }

  @Override
  @Transactional
  public void handle(SagaMessage.Event event) {
    UUID id = event.sagaId();
    switch (event) {
      case SagaMessage.BarcodeValidated e -> apply(id, Trigger.BARCODE_VALIDATED);
      case SagaMessage.BarcodeInvalid e -> apply(id, Trigger.BARCODE_INVALID);
      case SagaMessage.BalanceReserved e -> apply(id, Trigger.BALANCE_RESERVED);
      case SagaMessage.InsufficientFunds e -> apply(id, Trigger.INSUFFICIENT_FUNDS);
      case SagaMessage.SettlementOutcomeUnknown e -> apply(id, Trigger.SETTLEMENT_OUTCOME_UNKNOWN);
      case SagaMessage.ReservationCaptured e -> recordReservationOutcome(id, e);
      case SagaMessage.ReservationReleased e -> recordReservationOutcome(id, e);
      case SagaMessage.SettlementAccepted e -> apply(id, Trigger.SETTLEMENT_ACCEPTED);
      case SagaMessage.SettlementStatus e -> onSettlementStatus(id, e.status());
      case SagaMessage.SettlementCancelResult e -> {
        switch (e.outcome()) {
          case CANCELLED -> apply(id, Trigger.SETTLEMENT_CANCELLED);
          case ALREADY_SETTLED -> apply(id, Trigger.SETTLEMENT_CONFIRMED);
          case ALREADY_REJECTED -> apply(id, Trigger.SETTLEMENT_REJECTED);
          case IN_FLIGHT, UNREACHABLE -> recordInconclusive(id);
        }
      }
    }
  }

  /**
   * The scheduler's step for a due saga. In {@code RECEIVED} and
   * {@code VALIDATED} it sends the step's command again (both participants are
   * idempotent), or gives up on validation past the deadline. In
   * {@code RESERVED_BALANCE} it times out an unacknowledged
   * {@code SettlePayment}. In {@code SETTLEMENT_SENT} and
   * {@code SETTLEMENT_UNKNOWN} it asks settlement for the outcome. In
   * {@code DONE} and {@code REJECTED} (scheduled only while balance has not
   * confirmed) it resends the capture or release. A command already waiting in
   * the outbox is not appended twice.
   */
  @Transactional
  public void followUp(UUID sagaId) {
    Optional<Saga> locked = sagas.lockById(sagaId);
    if (locked.isEmpty()) {
      log.info("Ignoring follow-up for unknown saga {}", sagaId);
      return;
    }
    Saga saga = locked.get();
    switch (saga.state()) {
      case RECEIVED -> {
        if (!now().isBefore(saga.deadlineAt())) {
          apply(sagaId, Trigger.DEADLINE_PASSED);
          return;
        }
        resendStep(saga, new SagaMessage.ValidateBarcode(sagaId, saga.barcode()));
      }
      // Past the deadline too: balance may already hold the funds, and only its
      // answer tells.
      case VALIDATED -> resendStep(saga,
          new SagaMessage.ReserveBalance(sagaId, saga.payerAccountId(), saga.amountCents()));
      case RESERVED_BALANCE -> apply(sagaId, Trigger.SETTLEMENT_TIMED_OUT);
      case SETTLEMENT_SENT, SETTLEMENT_UNKNOWN -> {
        if (!outbox.hasUnsent(sagaId, "QuerySettlement")) {
          outbox.append(new SagaMessage.QuerySettlement(sagaId, saga.settlementKey()));
        }
      }
      case DONE, REJECTED -> {
        // Balance may have confirmed between the claim and this lock.
        if (saga.nextAttemptAt() == null) {
          return;
        }
        resendStep(saga, saga.state() == SagaState.DONE
            ? new SagaMessage.CaptureReservation(sagaId)
            : new SagaMessage.ReleaseReservation(sagaId));
      }
    }
  }

  private void resendStep(Saga saga, SagaMessage.Command command) {
    String type = command.getClass().getSimpleName();
    if (!outbox.hasUnsent(saga.id(), type)) {
      log.warn("No reply within step timeout, resending {} sagaId={} state={}", type, saga.id(), saga.state());
      outbox.append(command);
    }
    Instant now = now();
    sagas.update(withSchedule(saga, saga.attempts(), now.plus(stepTimeout), now));
  }

  /**
   * Maps a reply to {@code QuerySettlement}; replies in any state but SENT or
   * UNKNOWN are ignored.
   */
  private void onSettlementStatus(UUID sagaId, SagaMessage.SettlementStatus.Status status) {
    Optional<Saga> locked = sagas.lockById(sagaId);
    if (locked.isEmpty()) {
      log.info("Ignoring {} for unknown saga {}", status, sagaId);
      return;
    }
    Saga saga = locked.get();
    SagaState state = saga.state();
    if (state != SagaState.SETTLEMENT_SENT && state != SagaState.SETTLEMENT_UNKNOWN) {
      log.info("Ignoring settlement status sagaId={} state={} status={}", sagaId, state, status);
      return;
    }
    Instant now = now();
    switch (status) {
      case SETTLED -> apply(sagaId, Trigger.SETTLEMENT_CONFIRMED);
      case REJECTED -> apply(sagaId, Trigger.SETTLEMENT_REJECTED);
      case IN_FLIGHT -> {
        if (state == SagaState.SETTLEMENT_UNKNOWN) {
          apply(sagaId, Trigger.SETTLEMENT_ACCEPTED);
        } else if (!now.isBefore(saga.deadlineAt())) {
          // Settlement has it, so no cancel: keep asking, but back off. Warn once,
          // not on every poll.
          if (saga.attempts() == 0) {
            log.warn("Settlement still in flight past deadline, backing off sagaId={} deadline={}", sagaId,
                saga.deadlineAt());
          }
          recordInconclusive(sagaId);
        } else {
          // Fixed poll, no backoff: settlement answered and is still working on it, so
          // the
          // consecutive-failure backoff restarts.
          sagas.update(withSchedule(saga, 0, now.plus(pollInterval), now));
        }
      }
      case NEVER_SEEN -> {
        if (!now.isBefore(saga.deadlineAt())) {
          // Past the deadline a resend would be too late to pay: make sure settlement
          // never pays it.
          if (!outbox.hasUnsent(sagaId, "CancelSettlement")) {
            outbox.append(new SagaMessage.CancelSettlement(sagaId, saga.settlementKey()));
          }
          return;
        }
        if (state == SagaState.SETTLEMENT_SENT) {
          log.error("Settlement lost an accepted payment, resending sagaId={} key={}", sagaId,
              saga.settlementKey());
        }
        apply(sagaId, Trigger.SETTLEMENT_NOT_SEEN);
      }
      case UNREACHABLE -> {
        if (!now.isBefore(saga.deadlineAt())) {
          log.error("Saga {} past deadline, settlement unreachable, funds held", sagaId);
        }
        recordInconclusive(sagaId);
      }
    }
  }

  private void recordReservationOutcome(UUID sagaId, SagaMessage.Event event) {
    Optional<Saga> saga = sagas.lockById(sagaId);
    if (saga.isEmpty()) {
      log.info("Ignoring {} for unknown saga {}", event.getClass().getSimpleName(), sagaId);
      return;
    }
    Saga s = saga.get();
    if (s.nextAttemptAt() == null) {
      log.info("Ignoring duplicate {} sagaId={}", event.getClass().getSimpleName(), sagaId);
      return;
    }
    Instant now = now();
    sagas.recordTransition(sagaId, s.state(), s.state(), event.getClass().getSimpleName(), now);
    sagas.update(withSchedule(s, s.attempts(), null, now));
  }

  @Transactional
  public void recordInconclusive(UUID sagaId) {
    Optional<Saga> locked = sagas.lockById(sagaId);
    if (locked.isEmpty()) {
      return;
    }
    Saga s = locked.get();
    // Row is locked FOR UPDATE, so a concurrent terminal transition cannot slip in
    // after this check.
    if (s.state() != SagaState.SETTLEMENT_SENT && s.state() != SagaState.SETTLEMENT_UNKNOWN) {
      return;
    }
    Instant now = now();
    int attempts = s.attempts() + 1;
    long backoffMillis = Math.min(5_000L * (1L << Math.min(attempts, 20)), 300_000L);
    sagas.update(withSchedule(s, attempts, now.plusMillis(backoffMillis), now));
  }

  private static Saga withSchedule(Saga s, int attempts, Instant nextAttemptAt, Instant now) {
    return new Saga(s.id(), s.state(), s.reason(), s.lastTrigger(), s.barcode(), s.amountCents(),
        s.payerAccountId(), s.settlementKey(), attempts, s.resendCount(), nextAttemptAt, s.deadlineAt(),
        s.createdAt(), now);
  }

  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MICROS);
  }

  private static String hash(String s) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
