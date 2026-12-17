package com.boletopay.payment.adapter.in.web.dto;

import jakarta.validation.constraints.NotBlank;

public record PaymentRequest(@NotBlank String code, @NotBlank String payerAccountId) {
}
