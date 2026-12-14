package com.boletopay.payment.domain.boleto;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.support.RealBoletoSamples;
import org.junit.jupiter.api.Test;

class CheckDigitsTest {

    private static int digit(String s, int index) {
        return s.charAt(index) - '0';
    }

    @Test
    void mod10_matchesFieldDvsOfRealBankTitulos() {
        for (String linha : RealBoletoSamples.BANK_TITULO_LINHAS) {
            String d = linha.replaceAll("\\D", "");
            assertThat(CheckDigits.mod10(d.substring(0, 9))).isEqualTo(digit(d, 9));
            assertThat(CheckDigits.mod10(d.substring(10, 20))).isEqualTo(digit(d, 20));
            assertThat(CheckDigits.mod10(d.substring(21, 31))).isEqualTo(digit(d, 31));
        }
    }

    @Test
    void mod11BankTitulo_matchesGeneralDvOfRealBankTitulos() {
        for (String linha : RealBoletoSamples.BANK_TITULO_LINHAS) {
            String d = linha.replaceAll("\\D", "");
            String barcode = d.substring(0, 4) + d.charAt(32) + d.substring(33, 47)
                    + d.substring(4, 9) + d.substring(10, 20) + d.substring(21, 31);
            String without = barcode.substring(0, 4) + barcode.substring(5);
            assertThat(without).hasSize(43);
            assertThat(CheckDigits.mod11BankTitulo(without)).isEqualTo(digit(barcode, 4));
        }
    }

    @Test
    void mod10_matchesBlockDvsOfRealArrecadacaoPos3Equals6() {
        for (String linha : RealBoletoSamples.ARRECADACAO_MOD10_LINHAS) {
            String d = linha.replaceAll("\\D", "");
            assertThat(d).hasSize(48);
            assertThat(d.charAt(2)).isEqualTo('6');
            for (int block = 0; block < 4; block++) {
                int start = block * 12;
                assertThat(CheckDigits.mod10(d.substring(start, start + 11)))
                        .as("block %d of %s", block, linha)
                        .isEqualTo(digit(d, start + 11));
            }
        }
    }

    @Test
    void mod11Arrecadacao_matchesFebrabanWorkedExample() {
        assertThat(CheckDigits.mod11Arrecadacao(RealBoletoSamples.FEBRABAN_MOD11_WORKED_DIGITS))
                .isEqualTo(RealBoletoSamples.FEBRABAN_MOD11_WORKED_DV);
    }

    @Test
    void mod11BankTitulo_mapsRemainders0And1To1() {
        // raw = 11 - (sum % 11): remainder 0 -> 11, remainder 1 -> 10, remainder 10 -> 1; all must be 1
        // single digit d at the rightmost position has weight 2, so sum = 2d
        assertThat(CheckDigits.mod11BankTitulo("0")).isEqualTo(1);   // sum 0, remainder 0
        assertThat(CheckDigits.mod11BankTitulo("6")).isEqualTo(1);   // sum 12, remainder 1
        assertThat(CheckDigits.mod11BankTitulo("5")).isEqualTo(1);   // sum 10, remainder 10
        assertThat(CheckDigits.mod11BankTitulo("1")).isEqualTo(9);   // sum 2, remainder 2 -> 9 (unaffected)
    }

    @Test
    void mod11Arrecadacao_mapsRemainders0And1To0() {
        assertThat(CheckDigits.mod11Arrecadacao("0")).isEqualTo(0);  // sum 0, remainder 0
        assertThat(CheckDigits.mod11Arrecadacao("6")).isEqualTo(0);  // sum 12, remainder 1
        assertThat(CheckDigits.mod11Arrecadacao("1")).isEqualTo(9);  // sum 2, remainder 2 -> 9
    }

    @Test
    void mod11Arrecadacao_mapsRemainder10To1() {
        assertThat(CheckDigits.mod11Arrecadacao("5")).isEqualTo(1);  // sum 10, remainder 10 -> 11 - 10
    }
}
