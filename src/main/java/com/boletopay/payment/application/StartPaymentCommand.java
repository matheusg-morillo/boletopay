package com.boletopay.payment.application;

/** code is the raw barcode or linha digitável as the payer typed it. */
public record StartPaymentCommand(String idempotencyKey, String code, String payerAccountId) {}
