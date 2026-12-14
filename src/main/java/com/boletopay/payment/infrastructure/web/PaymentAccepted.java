package com.boletopay.payment.infrastructure.web;

import java.util.UUID;

public record PaymentAccepted(UUID workflowId, String status) {}
