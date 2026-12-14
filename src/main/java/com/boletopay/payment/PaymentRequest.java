package com.boletopay.payment;

import jakarta.validation.constraints.NotBlank;

public record PaymentRequest(@NotBlank String code, @NotBlank String payerAccountId) {}
