package com.boletopay.payment.domain.saga;

import java.time.Instant;
import java.util.UUID;

public record Saga(
        UUID id,
        SagaState state,
        String reason,
        String lastTrigger,
        String barcode,
        long amountCents,
        String payerAccountId,
        String settlementKey,
        int attempts,
        int resendCount,
        Instant nextAttemptAt,
        Instant deadlineAt,
        Instant createdAt,
        Instant updatedAt) {}
