package com.boletopay.boleto;

import java.time.Clock;
import java.time.LocalDate;
import org.springframework.stereotype.Component;

import static com.boletopay.boleto.BoletoReason.*;

@Component
public class BoletoParser {

    private final Clock clock;

    public BoletoParser(Clock clock) {
        this.clock = clock;
    }

    public ParsedBoleto parse(String raw) {
        String digits = raw.replaceAll("[\\s.\\-]", "");
        if (!digits.matches("\\d*")) {
            throw new InvalidBoletoException(NON_NUMERIC);
        }
        int length = digits.length();
        if (length != 44 && length != 47 && length != 48) {
            throw new InvalidBoletoException(INVALID_LENGTH);
        }
        boolean startsWith8 = digits.charAt(0) == '8';
        if ((length == 48 && !startsWith8) || (length == 47 && startsWith8)) {
            throw new InvalidBoletoException(INVALID_LENGTH);
        }
        return startsWith8 ? parseArrecadacao(digits) : parseBankTitulo(digits);
    }

    private ParsedBoleto parseBankTitulo(String digits) {
        String barcode;
        if (digits.length() == 47) {
            String l = digits;
            checkField(l.substring(0, 9), l.charAt(9), INVALID_DV_FIELD_1);
            checkField(l.substring(10, 20), l.charAt(20), INVALID_DV_FIELD_2);
            checkField(l.substring(21, 31), l.charAt(31), INVALID_DV_FIELD_3);
            barcode = l.substring(0, 4) + l.charAt(32) + l.substring(33, 47)
                    + l.substring(4, 9) + l.substring(10, 20) + l.substring(21, 31);
        } else {
            barcode = digits;
        }
        if (barcode.charAt(3) != '9') {
            throw new InvalidBoletoException(UNSUPPORTED_CURRENCY);
        }
        String withoutDv = barcode.substring(0, 4) + barcode.substring(5);
        if (CheckDigits.mod11BankTitulo(withoutDv) != barcode.charAt(4) - '0') {
            throw new InvalidBoletoException(INVALID_DV_GENERAL);
        }
        int factor = Integer.parseInt(barcode.substring(5, 9));
        LocalDate dueDate = DueDates.fromFactor(factor, LocalDate.now(clock)).orElse(null);
        long cents = Long.parseLong(barcode.substring(9, 19));
        return new ParsedBoleto(BoletoType.BANK_TITULO, barcode, cents, true, dueDate,
                barcode.substring(0, 3), null);
    }

    private ParsedBoleto parseArrecadacao(String digits) {
        char valueId = digits.charAt(2);
        if (valueId < '6' || valueId > '9') {
            throw new InvalidBoletoException(INVALID_VALUE_IDENTIFIER);
        }
        boolean mod10 = valueId == '6' || valueId == '7';
        String barcode;
        if (digits.length() == 48) {
            StringBuilder sb = new StringBuilder();
            BoletoReason[] reasons = {INVALID_DV_BLOCK_1, INVALID_DV_BLOCK_2, INVALID_DV_BLOCK_3, INVALID_DV_BLOCK_4};
            for (int i = 0; i < 4; i++) {
                String block = digits.substring(i * 12, i * 12 + 11);
                int dv = digits.charAt(i * 12 + 11) - '0';
                if (dv != arrecadacaoDv(block, mod10)) {
                    throw new InvalidBoletoException(reasons[i]);
                }
                sb.append(block);
            }
            barcode = sb.toString();
        } else {
            barcode = digits;
        }
        String withoutDv = barcode.substring(0, 3) + barcode.substring(4);
        if (arrecadacaoDv(withoutDv, mod10) != barcode.charAt(3) - '0') {
            throw new InvalidBoletoException(INVALID_DV_GENERAL);
        }
        boolean monetary = valueId == '6' || valueId == '8';
        Long cents = monetary ? Long.parseLong(barcode.substring(4, 15)) : null;
        return new ParsedBoleto(BoletoType.ARRECADACAO, barcode, cents, monetary, null,
                null, barcode.substring(1, 2));
    }

    private static int arrecadacaoDv(String digits, boolean mod10) {
        return mod10 ? CheckDigits.mod10(digits) : CheckDigits.mod11Arrecadacao(digits);
    }

    private static void checkField(String field, char dv, BoletoReason reason) {
        if (CheckDigits.mod10(field) != dv - '0') {
            throw new InvalidBoletoException(reason);
        }
    }
}
