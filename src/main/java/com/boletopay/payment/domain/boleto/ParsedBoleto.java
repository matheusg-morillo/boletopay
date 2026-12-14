package com.boletopay.payment.domain.boleto;

import java.time.LocalDate;

/** barcode is always the 44-digit form. amountCents is null when not monetary. */
public record ParsedBoleto(
        BoletoType type,
        String barcode,
        Long amountCents,
        boolean amountIsMonetary,
        LocalDate dueDate,
        String bankCode,
        String segment) {}
