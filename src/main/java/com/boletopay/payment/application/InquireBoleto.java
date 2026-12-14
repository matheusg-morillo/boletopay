package com.boletopay.payment.application;

import com.boletopay.payment.application.port.BeneficiarioRegistry;
import com.boletopay.payment.domain.boleto.BoletoParser;
import com.boletopay.payment.domain.boleto.ParsedBoleto;
import org.springframework.stereotype.Service;

@Service
public class InquireBoleto {

    public record Inquiry(ParsedBoleto boleto, BeneficiarioRegistry.Beneficiario beneficiario) {}

    private final BoletoParser parser;
    private final BeneficiarioRegistry registry;

    public InquireBoleto(BoletoParser parser, BeneficiarioRegistry registry) {
        this.parser = parser;
        this.registry = registry;
    }

    /** @throws com.boletopay.payment.domain.boleto.InvalidBoletoException when the code does not parse */
    public Inquiry inquire(String raw) {
        ParsedBoleto parsed = parser.parse(raw);
        return new Inquiry(parsed, registry.resolve(parsed));
    }
}
