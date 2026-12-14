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

    @Test void demoCodesParseToTheirMagicAmounts() {
        assertThat(parser.parse(DemoBoletos.HAPPY_150_00).amountCents()).isEqualTo(15000L);
        assertThat(parser.parse(DemoBoletos.REJECT_150_66).amountCents()).isEqualTo(15066L);
        assertThat(parser.parse(DemoBoletos.PARK_150_77).amountCents()).isEqualTo(15077L);
        assertThat(parser.parse(DemoBoletos.RESEND_150_88).amountCents()).isEqualTo(15088L);
        assertThat(parser.parse(DemoBoletos.RETRY_150_99).amountCents()).isEqualTo(15099L);
        var arr = parser.parse(DemoBoletos.ARRECADACAO_89_90);
        assertThat(arr.type()).isEqualTo(BoletoType.ARRECADACAO);
        assertThat(arr.amountCents()).isEqualTo(8990L);
        assertThat(DemoBoletos.ARRECADACAO_89_90.charAt(2)).isEqualTo('6');
    }

    BoletoParser clockedParser = new BoletoParser(Clock.fixed(Instant.parse("2026-12-13T12:00:00Z"), ZoneOffset.UTC));

    @Test void bankDemoCodesAreDueAtEndOf2030() {
        for (String linha : new String[] {DemoBoletos.HAPPY_150_00, DemoBoletos.REJECT_150_66,
                DemoBoletos.PARK_150_77, DemoBoletos.RESEND_150_88, DemoBoletos.RETRY_150_99}) {
            assertThat(clockedParser.parse(linha).dueDate()).isEqualTo(LocalDate.of(2030, 12, 31));
        }
    }
}
