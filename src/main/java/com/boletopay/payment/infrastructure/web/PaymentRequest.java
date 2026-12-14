package com.boletopay.payment.infrastructure.web;

import jakarta.validation.constraints.NotBlank;

public record PaymentRequest(@NotBlank String code, @NotBlank String payerAccountId) {}
