package com.boletopay.payment.application.port.in;

/** code is the raw barcode or linha digitável as the payer typed it. */
public record StartPaymentCommand(String idempotencyKey, String code, String payerAccountId) {
}
