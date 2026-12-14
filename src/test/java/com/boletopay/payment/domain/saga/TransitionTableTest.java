package com.boletopay.payment.domain.saga;

import static org.assertj.core.api.Assertions.assertThat;
import static java.util.stream.Collectors.toSet;

import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static com.boletopay.payment.domain.saga.SagaState.*;
import static com.boletopay.payment.domain.saga.Trigger.*;
import static com.boletopay.payment.domain.saga.Effect.*;

class TransitionTableTest {

    static Stream<Arguments> legal() {
        return Stream.of(
            Arguments.of(RECEIVED, BARCODE_VALIDATED, List.of(VALIDATED), RESERVE_BALANCE, null),
            Arguments.of(RECEIVED, BARCODE_INVALID, List.of(REJECTED), null, "INVALID_BARCODE"),
            Arguments.of(VALIDATED, BALANCE_RESERVED, List.of(RESERVED_BALANCE, SETTLEMENT_SENT), SETTLE_PAYMENT, null),
            Arguments.of(VALIDATED, INSUFFICIENT_FUNDS, List.of(REJECTED), null, "INSUFFICIENT_FUNDS"),

            Arguments.of(SETTLEMENT_SENT, SETTLEMENT_CONFIRMED, List.of(DONE), CAPTURE_RESERVATION, null),
            Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_CONFIRMED, List.of(DONE), CAPTURE_RESERVATION, null),
            Arguments.of(SETTLEMENT_SENT, SETTLEMENT_REJECTED, List.of(REJECTED), RELEASE_RESERVATION, "SETTLEMENT_REJECTED"),
            Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_REJECTED, List.of(REJECTED), RELEASE_RESERVATION, "SETTLEMENT_REJECTED"),
            Arguments.of(SETTLEMENT_SENT, SETTLEMENT_NOT_SEEN, List.of(SETTLEMENT_SENT), SETTLE_PAYMENT, null),
            Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_NOT_SEEN, List.of(SETTLEMENT_SENT), SETTLE_PAYMENT, null),
            Arguments.of(SETTLEMENT_SENT, SETTLEMENT_CANCELLED, List.of(REJECTED), RELEASE_RESERVATION, "SETTLEMENT_ABANDONED"),
            Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_CANCELLED, List.of(REJECTED), RELEASE_RESERVATION, "SETTLEMENT_ABANDONED"),

            Arguments.of(SETTLEMENT_SENT, SETTLEMENT_OUTCOME_UNKNOWN, List.of(SETTLEMENT_UNKNOWN), null, null)
        );
    }

    @ParameterizedTest
    @MethodSource("legal")
    void legalTransition(SagaState from, Trigger t, List<SagaState> path, Effect effect, String reason) {
        assertThat(TransitionTable.next(from, t)).contains(new Transition(path, effect, reason));
    }

    @Test
    void everyOtherPairIsIllegal() {
        Set<String> legalKeys = legal().map(a -> a.get()[0] + "/" + a.get()[1]).collect(toSet());
        for (SagaState s : SagaState.values()) {
            for (Trigger t : Trigger.values()) {
                if (!legalKeys.contains(s + "/" + t)) {
                    assertThat(TransitionTable.next(s, t)).as(s + "/" + t).isEmpty();
                }
            }
        }
    }

    @Test
    void terminalStatesAbsorbEverything() {
        for (Trigger t : Trigger.values()) {
            assertThat(TransitionTable.next(DONE, t)).isEmpty();
            assertThat(TransitionTable.next(REJECTED, t)).isEmpty();
        }
    }

    @Test
    void timeoutNeverCompensates() {
        assertThat(TransitionTable.next(SETTLEMENT_SENT, SETTLEMENT_OUTCOME_UNKNOWN).orElseThrow().effect()).isNull();
    }
}
