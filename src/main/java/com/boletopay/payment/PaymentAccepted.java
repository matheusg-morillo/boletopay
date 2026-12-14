package com.boletopay.payment;

import java.util.UUID;

public record PaymentAccepted(UUID workflowId, String status) {}
