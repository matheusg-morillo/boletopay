package com.boletopay.boleto;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/boletos")
public class BoletoController {

    private final BoletoParser parser;
    private final BeneficiarioRegistry registry;

    public BoletoController(BoletoParser parser, BeneficiarioRegistry registry) {
        this.parser = parser;
        this.registry = registry;
    }

    @GetMapping
    @Operation(summary = "Inquire a boleto",
            description = "Validates a barcode or linha digitável and returns amount, due date and beneficiário "
                    + "with explicit provenance (COMPUTED, MOCKED or NOT_AVAILABLE).")
    public InquiryResponse inquire(
            @Parameter(description = "44-digit barcode, 47-digit bank título linha digitável or 48-digit "
                    + "arrecadação linha digitável") @RequestParam String code) {
        ParsedBoleto parsed = parser.parse(code);
        return InquiryResponse.from(parsed, registry.resolve(parsed));
    }
}
