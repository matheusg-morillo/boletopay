package com.boletopay.payment.adapter.in.web.dto;

import java.util.UUID;

public record PaymentAccepted(UUID workflowId, String status) {
}
