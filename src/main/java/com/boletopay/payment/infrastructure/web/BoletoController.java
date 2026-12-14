package com.boletopay.payment.infrastructure.web;

import com.boletopay.payment.application.InquireBoleto;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/boletos")
public class BoletoController {

    private final InquireBoleto inquireBoleto;

    public BoletoController(InquireBoleto inquireBoleto) {
        this.inquireBoleto = inquireBoleto;
    }

    @GetMapping
    @Operation(summary = "Inquire a boleto",
            description = "Validates a barcode or linha digitável and returns amount, due date and beneficiário "
                    + "with explicit provenance (COMPUTED, MOCKED or NOT_AVAILABLE).")
    public InquiryResponse inquire(
            @Parameter(description = "44-digit barcode, 47-digit bank título linha digitável or 48-digit "
                    + "arrecadação linha digitável") @RequestParam String code) {
        InquireBoleto.Inquiry inquiry = inquireBoleto.inquire(code);
        return InquiryResponse.from(inquiry.boleto(), inquiry.beneficiario());
    }
}
