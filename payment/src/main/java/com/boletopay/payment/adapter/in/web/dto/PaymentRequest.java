package com.boletopay.payment.adapter.in.web.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * {@code payerAccountId} is checked here so an id that balance's path or Tomcat
 * would reject (a {@code /}, kilobytes of text) never leaves payment.
 */
public record PaymentRequest(
    @NotBlank String code,
    @NotBlank @Size(max = 64) @Pattern(regexp = "[A-Za-z0-9-]+") String payerAccountId) {
}
