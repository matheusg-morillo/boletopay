package com.boletopay.payment.adapter.in.web;

import java.util.UUID;

public record PaymentAccepted(UUID workflowId, String status) {}
