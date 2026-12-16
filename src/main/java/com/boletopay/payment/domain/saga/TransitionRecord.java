package com.boletopay.payment.domain.saga;

import java.time.Instant;

public record TransitionRecord(SagaState from, SagaState to, String trigger, Instant at) {
}
