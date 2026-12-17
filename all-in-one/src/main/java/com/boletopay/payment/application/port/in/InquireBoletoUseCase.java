package com.boletopay.payment.application.port.in;

import com.boletopay.payment.domain.boleto.Beneficiario;
import com.boletopay.payment.domain.boleto.ParsedBoleto;

public interface InquireBoletoUseCase {

  record Inquiry(ParsedBoleto boleto, Beneficiario beneficiario) {
  }

  /**
   * @throws com.boletopay.payment.domain.boleto.InvalidBoletoException when the
   *                                                                    code does
   *                                                                    not parse
   */
  Inquiry inquire(String raw);
}
