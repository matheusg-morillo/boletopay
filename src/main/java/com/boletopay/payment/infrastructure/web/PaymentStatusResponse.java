package com.boletopay.payment.infrastructure.web;

import com.boletopay.payment.domain.saga.SagaRepository.TransitionRecord;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record PaymentStatusResponse(
        UUID workflowId,
        String status,
        String step,
        String reason,
        String reservation,
        int attempts,
        int resendCount,
        Instant deadline,
        List<TransitionRecord> history) {}
