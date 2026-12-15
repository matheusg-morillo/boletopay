package com.boletopay.payment.adapter.in.web;

import com.boletopay.payment.application.port.in.InquireBoletoUseCase;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/boletos")
public class BoletoController {

    private final InquireBoletoUseCase inquireBoleto;

    public BoletoController(InquireBoletoUseCase inquireBoleto) {
        this.inquireBoleto = inquireBoleto;
    }

    @GetMapping
    @Operation(summary = "Inquire a boleto",
            description = "Validates a barcode or linha digitável and returns amount, due date and beneficiário "
                    + "with explicit provenance (COMPUTED, MOCKED or NOT_AVAILABLE).")
    public InquiryResponse inquire(
            @Parameter(description = "44-digit barcode, 47-digit bank título linha digitável or 48-digit "
                    + "arrecadação linha digitável") @RequestParam String code) {
        InquireBoletoUseCase.Inquiry inquiry = inquireBoleto.inquire(code);
        return InquiryResponse.from(inquiry.boleto(), inquiry.beneficiario());
    }
}
