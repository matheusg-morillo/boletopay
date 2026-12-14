package com.boletopay.payment.domain.boleto;

import com.boletopay.support.BoletoTestFactory;
import com.boletopay.support.RealBoletoSamples;
import com.boletopay.support.RealBoletoSamples.Sample;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

import static com.boletopay.payment.domain.boleto.BoletoReason.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BoletoParserTest {

    static Clock clockAt(LocalDate date) {
        return Clock.fixed(date.atStartOfDay().toInstant(ZoneOffset.UTC), ZoneOffset.UTC);
    }

    BoletoParser parser = new BoletoParser(Clock.fixed(Instant.parse("2026-01-15T12:00:00Z"), ZoneOffset.UTC));

    private void assertReason(String raw, BoletoReason reason) {
        assertThatThrownBy(() -> parser.parse(raw))
                .isInstanceOf(InvalidBoletoException.class)
                .extracting(e -> ((InvalidBoletoException) e).reason())
                .isEqualTo(reason);
    }

    private static String bump(String digits, int index) {
        char c = (char) ('0' + (digits.charAt(index) - '0' + 1) % 10);
        return digits.substring(0, index) + c + digits.substring(index + 1);
    }

    @Test void realBankTitulosParseToSourceValues() {
        for (Sample s : RealBoletoSamples.BANK_TITULO) {
            LocalDate near = s.dueDate() != null ? s.dueDate() : LocalDate.of(2026, 1, 15);
            ParsedBoleto p = new BoletoParser(clockAt(near)).parse(s.linha());
            assertThat(p.type()).as(s.source()).isEqualTo(BoletoType.BANK_TITULO);
            assertThat(p.barcode()).hasSize(44);
            assertThat(p.bankCode()).isEqualTo(s.linha().substring(0, 3));
            assertThat(p.segment()).isNull();
            assertThat(p.amountIsMonetary()).isTrue();
            if (s.amountCents() != null) assertThat(p.amountCents()).as(s.source()).isEqualTo(s.amountCents());
            if (s.dueDate() != null) assertThat(p.dueDate()).as(s.source()).isEqualTo(s.dueDate());
        }
    }

    @Test void realArrecadacaoMod10AndMod11Parse() {
        for (Sample s : RealBoletoSamples.ARRECADACAO_MOD10) {
            ParsedBoleto p = parser.parse(s.linha());
            assertThat(p.type()).isEqualTo(BoletoType.ARRECADACAO);
            assertThat(p.barcode()).hasSize(44);
            assertThat(p.bankCode()).isNull();
            assertThat(p.dueDate()).isNull();
            assertThat(p.segment()).isEqualTo(s.linha().substring(1, 2));
            if (s.amountCents() != null) assertThat(p.amountCents()).isEqualTo(s.amountCents());
        }
        for (Sample s : RealBoletoSamples.ARRECADACAO_MOD11) {
            assertThat(parser.parse(s.linha()).type()).isEqualTo(BoletoType.ARRECADACAO);
        }
    }

    @Test void arrecadacaoWithThirdDigit8TakesTheMod11Path() {
        long cents = 8990;
        String linha = BoletoTestFactory.arrecadacaoLinha('2', '8', cents);
        ParsedBoleto p = parser.parse(linha);
        assertThat(p.amountIsMonetary()).isTrue();
        assertThat(p.amountCents()).isEqualTo(cents);
        // Swap in the mod10 DV for the first block whose mod10 and mod11 DVs differ: it must be rejected,
        // which can only happen if the parser validates that block with mod11.
        BoletoReason[] reasons = {INVALID_DV_BLOCK_1, INVALID_DV_BLOCK_2, INVALID_DV_BLOCK_3, INVALID_DV_BLOCK_4};
        int differing = -1;
        for (int i = 0; i < 4 && differing < 0; i++) {
            String block = linha.substring(i * 12, i * 12 + 11);
            if (CheckDigits.mod10(block) != CheckDigits.mod11Arrecadacao(block)) differing = i;
        }
        assertThat(differing).as("a block where mod10 and mod11 DVs differ").isGreaterThanOrEqualTo(0);
        String block = linha.substring(differing * 12, differing * 12 + 11);
        String swapped = linha.substring(0, differing * 12 + 11) + CheckDigits.mod10(block)
                + linha.substring(differing * 12 + 12);
        assertReason(swapped, reasons[differing]);
    }

    @Test void linhaAndBarcodeFormsGiveTheSameResult() {
        for (String linha : java.util.stream.Stream.concat(
                RealBoletoSamples.BANK_TITULO_LINHAS.stream(),
                RealBoletoSamples.ARRECADACAO_MOD10_LINHAS.stream()).toList()) {
            ParsedBoleto fromLinha = new BoletoParser(clockAt(LocalDate.of(2006, 1, 1))).parse(linha);
            ParsedBoleto fromBarcode = new BoletoParser(clockAt(LocalDate.of(2006, 1, 1))).parse(fromLinha.barcode());
            assertThat(fromBarcode).isEqualTo(fromLinha);
        }
    }

    @Test void formattingIsStripped() {
        String formatted = RealBoletoSamples.BANK_TITULO.get(0).linha();
        String plain = formatted.replaceAll("\\D", "");
        BoletoParser p = new BoletoParser(clockAt(LocalDate.of(2002, 5, 1)));
        assertThat(p.parse(" " + formatted + " ")).isEqualTo(p.parse(plain));
        assertThat(p.parse(plain.substring(0, 5) + "-" + plain.substring(5))).isEqualTo(p.parse(plain));
    }

    @Test void rejectsNonNumeric() { assertReason("abc", NON_NUMERIC); }
    @Test void rejectsWrongLength() { assertReason("1".repeat(46), INVALID_LENGTH); }
    @Test void rejectsFamilyLengthMismatch() {
        assertReason("8" + "1".repeat(46), INVALID_LENGTH);
        assertReason("1" + "1".repeat(47), INVALID_LENGTH);
    }

    @Test void rejectsEachFieldDvOffByOne() {
        String l = BoletoTestFactory.bankTituloLinha("341", 9000, 15000);
        assertReason(bump(l, 9), INVALID_DV_FIELD_1);
        assertReason(bump(l, 20), INVALID_DV_FIELD_2);
        assertReason(bump(l, 31), INVALID_DV_FIELD_3);
    }

    @Test void rejectsGeneralDvOffByOne() {
        assertReason(bump(BoletoTestFactory.bankTituloLinha("341", 9000, 15000), 32), INVALID_DV_GENERAL);
    }

    @Test void rejectsUnsupportedCurrency() {
        String barcode = BoletoTestFactory.bankTituloLinha("341", 9000, 15000);
        String l = barcode.substring(0, 3) + "0" + barcode.substring(4);
        // fix field 1 DV so the currency check is what fails
        String f1 = l.substring(0, 9);
        assertReason(f1 + CheckDigits.mod10(f1) + l.substring(10), UNSUPPORTED_CURRENCY);
    }

    @Test void rejectsEachArrecadacaoBlockDvOffByOne() {
        for (char id : new char[] {'6', '8'}) {
            String l = BoletoTestFactory.arrecadacaoLinha('2', id, 8990);
            assertReason(bump(l, 11), INVALID_DV_BLOCK_1);
            assertReason(bump(l, 23), INVALID_DV_BLOCK_2);
            assertReason(bump(l, 35), INVALID_DV_BLOCK_3);
            assertReason(bump(l, 47), INVALID_DV_BLOCK_4);
        }
    }

    @Test void rejectsArrecadacaoGeneralDvOffByOne() {
        // 44-digit barcode form has no block DVs, so the general DV is the only check
        String l = BoletoTestFactory.arrecadacaoLinha('2', '6', 8990);
        String barcode = l.substring(0, 11) + l.substring(12, 23) + l.substring(24, 35) + l.substring(36, 47);
        assertReason(bump(barcode, 3), INVALID_DV_GENERAL);
    }

    @Test void rejectsValueIdentifierOutside6To9() {
        assertReason("8" + "2" + "5" + "0".repeat(45), INVALID_VALUE_IDENTIFIER);
    }

    @Test void referenceQuantityIsNotMonetary() {
        var p = parser.parse(BoletoTestFactory.arrecadacaoLinha('2', '7', 12345));
        assertThat(p.amountIsMonetary()).isFalse();
        assertThat(p.amountCents()).isNull();
    }

    @Test void factorZeroHasNoDueDateAndZeroAmountParses() {
        var p = parser.parse(BoletoTestFactory.bankTituloLinha("341", 0, 0));
        assertThat(p.dueDate()).isNull();
        assertThat(p.amountCents()).isZero();
    }
}
