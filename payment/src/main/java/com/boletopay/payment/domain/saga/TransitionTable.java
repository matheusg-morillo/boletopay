package com.boletopay.payment.domain.saga;

import static com.boletopay.payment.domain.saga.Effect.CAPTURE_RESERVATION;
import static com.boletopay.payment.domain.saga.Effect.RELEASE_RESERVATION;
import static com.boletopay.payment.domain.saga.Effect.RESERVE_BALANCE;
import static com.boletopay.payment.domain.saga.Effect.SETTLE_PAYMENT;
import static com.boletopay.payment.domain.saga.SagaState.DONE;
import static com.boletopay.payment.domain.saga.SagaState.REJECTED;
import static com.boletopay.payment.domain.saga.SagaState.RESERVED_BALANCE;
import static com.boletopay.payment.domain.saga.SagaState.RECEIVED;
import static com.boletopay.payment.domain.saga.SagaState.SETTLEMENT_SENT;
import static com.boletopay.payment.domain.saga.SagaState.SETTLEMENT_UNKNOWN;
import static com.boletopay.payment.domain.saga.SagaState.VALIDATED;

import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;

public final class TransitionTable {

  private static final Map<SagaState, Map<Trigger, Transition>> TABLE = new EnumMap<>(SagaState.class);

  static {
    put(RECEIVED, Trigger.BARCODE_VALIDATED, VALIDATED, RESERVE_BALANCE, null);
    put(RECEIVED, Trigger.BARCODE_INVALID, REJECTED, null, "INVALID_BARCODE");
    // No funds are held before VALIDATED, so giving up on validation needs no
    // compensation.
    put(RECEIVED, Trigger.DEADLINE_PASSED, REJECTED, null, "VALIDATION_ABANDONED");

    put(VALIDATED, Trigger.BALANCE_RESERVED, RESERVED_BALANCE, SETTLE_PAYMENT, null);
    put(VALIDATED, Trigger.INSUFFICIENT_FUNDS, REJECTED, null, "INSUFFICIENT_FUNDS");

    // SettlePayment is out and settlement has not acknowledged it yet.
    put(RESERVED_BALANCE, Trigger.SETTLEMENT_ACCEPTED, SETTLEMENT_SENT, null, null);
    put(RESERVED_BALANCE, Trigger.SETTLEMENT_OUTCOME_UNKNOWN, SETTLEMENT_UNKNOWN, null, null);
    put(RESERVED_BALANCE, Trigger.SETTLEMENT_TIMED_OUT, SETTLEMENT_UNKNOWN, null, null);

    // Settlement accepted the payment: its outcome is polled.
    put(SETTLEMENT_SENT, Trigger.SETTLEMENT_CONFIRMED, DONE, CAPTURE_RESERVATION, null);
    put(SETTLEMENT_SENT, Trigger.SETTLEMENT_REJECTED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_REJECTED");
    put(SETTLEMENT_SENT, Trigger.SETTLEMENT_NOT_SEEN, RESERVED_BALANCE, SETTLE_PAYMENT, null);
    put(SETTLEMENT_SENT, Trigger.SETTLEMENT_CANCELLED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_ABANDONED");

    // No answer is coming: reconciliation asks settlement what happened.
    put(SETTLEMENT_UNKNOWN, Trigger.SETTLEMENT_CONFIRMED, DONE, CAPTURE_RESERVATION, null);
    put(SETTLEMENT_UNKNOWN, Trigger.SETTLEMENT_REJECTED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_REJECTED");
    put(SETTLEMENT_UNKNOWN, Trigger.SETTLEMENT_NOT_SEEN, RESERVED_BALANCE, SETTLE_PAYMENT, null);
    put(SETTLEMENT_UNKNOWN, Trigger.SETTLEMENT_ACCEPTED, SETTLEMENT_SENT, null, null);
    put(SETTLEMENT_UNKNOWN, Trigger.SETTLEMENT_CANCELLED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_ABANDONED");
  }

  private TransitionTable() {
  }

  public static Optional<Transition> next(SagaState from, Trigger trigger) {
    return Optional.ofNullable(TABLE.getOrDefault(from, Map.of()).get(trigger));
  }

  private static void put(SagaState from, Trigger trigger, SagaState to, Effect effect, String reason) {
    TABLE.computeIfAbsent(from, s -> new EnumMap<>(Trigger.class))
        .put(trigger, new Transition(to, effect, reason));
  }
}
