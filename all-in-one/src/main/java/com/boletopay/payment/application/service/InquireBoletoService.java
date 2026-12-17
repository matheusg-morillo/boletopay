package com.boletopay.payment.application.service;

import com.boletopay.payment.application.port.in.InquireBoletoUseCase;
import com.boletopay.payment.application.port.out.BeneficiarioRegistry;
import com.boletopay.payment.domain.boleto.BoletoParser;
import com.boletopay.payment.domain.boleto.ParsedBoleto;
import org.springframework.stereotype.Service;

@Service
public class InquireBoletoService implements InquireBoletoUseCase {

  private final BoletoParser parser;
  private final BeneficiarioRegistry registry;

  public InquireBoletoService(BoletoParser parser, BeneficiarioRegistry registry) {
    this.parser = parser;
    this.registry = registry;
  }

  /**
   * @throws com.boletopay.payment.domain.boleto.InvalidBoletoException when the
   *                                                                    code does
   *                                                                    not parse
   */
  @Override
  public Inquiry inquire(String raw) {
    ParsedBoleto parsed = parser.parse(raw);
    return new Inquiry(parsed, registry.resolve(parsed));
  }
}
