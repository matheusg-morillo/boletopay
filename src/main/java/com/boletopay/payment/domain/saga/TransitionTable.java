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
import java.util.List;
import java.util.Map;
import java.util.Optional;

public final class TransitionTable {

    private static final Map<SagaState, Map<Trigger, Transition>> TABLE = new EnumMap<>(SagaState.class);

    static {
        put(RECEIVED, Trigger.BARCODE_VALIDATED, List.of(VALIDATED), RESERVE_BALANCE, null);
        put(RECEIVED, Trigger.BARCODE_INVALID, List.of(REJECTED), null, "INVALID_BARCODE");

        put(VALIDATED, Trigger.BALANCE_RESERVED, List.of(RESERVED_BALANCE, SETTLEMENT_SENT), SETTLE_PAYMENT, null);
        put(VALIDATED, Trigger.INSUFFICIENT_FUNDS, List.of(REJECTED), null, "INSUFFICIENT_FUNDS");

        // SettlePayment is out and its answer is expected.
        put(SETTLEMENT_SENT, Trigger.SETTLEMENT_CONFIRMED, List.of(DONE), CAPTURE_RESERVATION, null);
        put(SETTLEMENT_SENT, Trigger.SETTLEMENT_REJECTED, List.of(REJECTED), RELEASE_RESERVATION, "SETTLEMENT_REJECTED");
        put(SETTLEMENT_SENT, Trigger.SETTLEMENT_OUTCOME_UNKNOWN, List.of(SETTLEMENT_UNKNOWN), null, null);
        put(SETTLEMENT_SENT, Trigger.SETTLEMENT_TIMED_OUT, List.of(SETTLEMENT_UNKNOWN), null, null);

        // No answer is coming: reconciliation asks settlement what happened.
        put(SETTLEMENT_UNKNOWN, Trigger.SETTLEMENT_CONFIRMED, List.of(DONE), CAPTURE_RESERVATION, null);
        put(SETTLEMENT_UNKNOWN, Trigger.SETTLEMENT_REJECTED, List.of(REJECTED), RELEASE_RESERVATION, "SETTLEMENT_REJECTED");
        put(SETTLEMENT_UNKNOWN, Trigger.SETTLEMENT_NOT_SEEN, List.of(SETTLEMENT_SENT), SETTLE_PAYMENT, null);
        put(SETTLEMENT_UNKNOWN, Trigger.SETTLEMENT_CANCELLED, List.of(REJECTED), RELEASE_RESERVATION, "SETTLEMENT_ABANDONED");
    }

    private TransitionTable() {
    }

    public static Optional<Transition> next(SagaState from, Trigger trigger) {
        return Optional.ofNullable(TABLE.getOrDefault(from, Map.of()).get(trigger));
    }

    private static void put(SagaState from, Trigger trigger, List<SagaState> path, Effect effect, String reason) {
        TABLE.computeIfAbsent(from, s -> new EnumMap<>(Trigger.class))
             .put(trigger, new Transition(path, effect, reason));
    }
}
