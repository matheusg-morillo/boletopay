package com.boletopay.payment.domain.saga;

import java.util.List;

/**
 * @param path   every state entered, in order; the last element is the new state
 * @param effect side effect to run, or null when none
 * @param reason failure reason code, or null when none
 */
public record Transition(List<SagaState> path, Effect effect, String reason) {

    public Transition {
        path = List.copyOf(path);
    }
}
