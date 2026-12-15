package com.boletopay.payment.adapter.in.web;

import com.boletopay.payment.application.port.out.BeneficiarioRegistry;
import com.boletopay.payment.domain.boleto.BoletoType;
import com.boletopay.payment.domain.boleto.ParsedBoleto;
import com.boletopay.shared.domain.Masking;
import com.fasterxml.jackson.annotation.JsonInclude;
import java.math.BigDecimal;
import java.time.LocalDate;

public record InquiryResponse(
        String normalizedBarcode,
        BoletoType type,
        boolean valid,
        Amount amount,
        DueDate dueDate,
        Beneficiario beneficiario) {

    public enum Source { COMPUTED, MOCKED, NOT_AVAILABLE }

    /** value stays in the JSON as null when NOT_AVAILABLE; reason is omitted when absent. */
    public record Amount(String value, String currency, Source source,
                         @JsonInclude(JsonInclude.Include.NON_NULL) String reason) {}

    public record DueDate(LocalDate value, Source source,
                          @JsonInclude(JsonInclude.Include.NON_NULL) String reason) {}

    public record Beneficiario(String name, String document, Source source) {}

    public static InquiryResponse from(ParsedBoleto b, BeneficiarioRegistry.Beneficiario ben) {
        Amount amount = b.amountIsMonetary() && b.amountCents() != null
                ? new Amount(BigDecimal.valueOf(b.amountCents(), 2).toPlainString(), "BRL", Source.COMPUTED, null)
                : new Amount(null, "BRL", Source.NOT_AVAILABLE,
                        "Value identifier indicates a reference quantity, not a monetary amount");
        DueDate dueDate = b.dueDate() != null
                ? new DueDate(b.dueDate(), Source.COMPUTED, null)
                : new DueDate(null, Source.NOT_AVAILABLE, b.type() == BoletoType.ARRECADACAO
                        ? "Arrecadação barcodes do not encode a due date"
                        : "Due date factor is 0 (no due date)");
        return new InquiryResponse(Masking.barcode(b.barcode()), b.type(), true, amount, dueDate,
                new Beneficiario(ben.name(), Masking.barcode(ben.document()), Source.MOCKED));
    }
}
