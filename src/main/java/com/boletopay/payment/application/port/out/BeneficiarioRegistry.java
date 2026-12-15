package com.boletopay.payment.application.port.out;

import com.boletopay.payment.domain.boleto.Beneficiario;
import com.boletopay.payment.domain.boleto.ParsedBoleto;

public interface BeneficiarioRegistry {

    Beneficiario resolve(ParsedBoleto boleto);
}
