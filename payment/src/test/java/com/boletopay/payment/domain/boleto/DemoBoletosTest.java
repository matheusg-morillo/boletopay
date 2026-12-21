package com.boletopay.payment.domain.boleto;

import com.boletopay.support.DemoBoletos;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DemoBoletosTest {

  BoletoParser parser = new BoletoParser(Clock.fixed(Instant.parse("2026-01-15T12:00:00Z"), ZoneOffset.UTC));

  @Test
  void demoCodesParseToTheirAmounts() {
    assertThat(parser.parse(DemoBoletos.HAPPY_150_00).amountCents()).isEqualTo(15000L);
    var arr = parser.parse(DemoBoletos.ARRECADACAO_89_90);
    assertThat(arr.type()).isEqualTo(BoletoType.ARRECADACAO);
    assertThat(arr.amountCents()).isEqualTo(8990L);
    assertThat(DemoBoletos.ARRECADACAO_89_90.charAt(2)).isEqualTo('6');
  }

  BoletoParser clockedParser = new BoletoParser(Clock.fixed(Instant.parse("2026-12-13T12:00:00Z"), ZoneOffset.UTC));

  @Test
  void bankDemoCodeIsDueAtEndOf2030() {
    assertThat(clockedParser.parse(DemoBoletos.HAPPY_150_00).dueDate()).isEqualTo(LocalDate.of(2030, 12, 31));
  }
}
