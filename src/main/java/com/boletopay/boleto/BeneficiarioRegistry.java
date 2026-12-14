package com.boletopay.boleto;

public interface BeneficiarioRegistry {

    Beneficiario resolve(ParsedBoleto boleto);

    record Beneficiario(String name, String document) {}
}
