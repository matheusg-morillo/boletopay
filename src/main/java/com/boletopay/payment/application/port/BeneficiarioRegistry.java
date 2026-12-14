package com.boletopay.payment.application.port;

import com.boletopay.payment.domain.boleto.ParsedBoleto;

public interface BeneficiarioRegistry {

    Beneficiario resolve(ParsedBoleto boleto);

    record Beneficiario(String name, String document) {}
}
