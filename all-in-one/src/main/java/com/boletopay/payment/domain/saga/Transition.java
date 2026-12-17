package com.boletopay.payment.domain.saga;

/**
 * @param to     the state entered
 * @param effect side effect to run, or null when none
 * @param reason failure reason code, or null when none
 */
public record Transition(SagaState to, Effect effect, String reason) {
}
