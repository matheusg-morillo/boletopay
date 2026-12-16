package com.boletopay.payment.domain.saga;

import static org.assertj.core.api.Assertions.assertThat;
import static java.util.stream.Collectors.toSet;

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
            Arguments.of(RECEIVED, BARCODE_VALIDATED, VALIDATED, RESERVE_BALANCE, null),
            Arguments.of(RECEIVED, BARCODE_INVALID, REJECTED, null, "INVALID_BARCODE"),
            Arguments.of(VALIDATED, BALANCE_RESERVED, RESERVED_BALANCE, SETTLE_PAYMENT, null),
            Arguments.of(VALIDATED, INSUFFICIENT_FUNDS, REJECTED, null, "INSUFFICIENT_FUNDS"),

            Arguments.of(RESERVED_BALANCE, SETTLEMENT_ACCEPTED, SETTLEMENT_SENT, null, null),
            Arguments.of(RESERVED_BALANCE, SETTLEMENT_OUTCOME_UNKNOWN, SETTLEMENT_UNKNOWN, null, null),
            Arguments.of(RESERVED_BALANCE, SETTLEMENT_TIMED_OUT, SETTLEMENT_UNKNOWN, null, null),

            Arguments.of(SETTLEMENT_SENT, SETTLEMENT_CONFIRMED, DONE, CAPTURE_RESERVATION, null),
            Arguments.of(SETTLEMENT_SENT, SETTLEMENT_REJECTED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_REJECTED"),
            Arguments.of(SETTLEMENT_SENT, SETTLEMENT_NOT_SEEN, RESERVED_BALANCE, SETTLE_PAYMENT, null),
            Arguments.of(SETTLEMENT_SENT, SETTLEMENT_CANCELLED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_ABANDONED"),

            Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_CONFIRMED, DONE, CAPTURE_RESERVATION, null),
            Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_REJECTED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_REJECTED"),
            Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_NOT_SEEN, RESERVED_BALANCE, SETTLE_PAYMENT, null),
            Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_ACCEPTED, SETTLEMENT_SENT, null, null),
            Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_CANCELLED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_ABANDONED")
        );
    }

    @ParameterizedTest
    @MethodSource("legal")
    void legalTransition(SagaState from, Trigger t, SagaState to, Effect effect, String reason) {
        assertThat(TransitionTable.next(from, t)).contains(new Transition(to, effect, reason));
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
        assertThat(TransitionTable.next(RESERVED_BALANCE, SETTLEMENT_OUTCOME_UNKNOWN).orElseThrow().effect()).isNull();
        assertThat(TransitionTable.next(RESERVED_BALANCE, SETTLEMENT_TIMED_OUT).orElseThrow().effect()).isNull();
    }
}
