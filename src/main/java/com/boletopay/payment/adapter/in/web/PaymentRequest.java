package com.boletopay.payment.adapter.in.web;

import jakarta.validation.constraints.NotBlank;

public record PaymentRequest(@NotBlank String code, @NotBlank String payerAccountId) {}
