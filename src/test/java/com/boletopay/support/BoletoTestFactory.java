package com.boletopay.support;

import com.boletopay.payment.domain.boleto.CheckDigits;

/** Builds structurally valid linhas for demo codes and mutations. Never DV proof: it uses the same CheckDigits. */
public final class BoletoTestFactory {

    private BoletoTestFactory() {}

    /** 47-digit linha, currency 9, free field (25 digits) all zeros. */
    public static String bankTituloLinha(String bank3, int factor, long cents) {
        String rest = String.format("%04d%010d%s", factor, cents, "0".repeat(25));
        String withoutDv = bank3 + "9" + rest;
        String barcode = bank3 + "9" + CheckDigits.mod11BankTitulo(withoutDv) + rest;
        String f1 = barcode.substring(0, 4) + barcode.substring(19, 24);
        String f2 = barcode.substring(24, 34);
        String f3 = barcode.substring(34, 44);
        return f1 + CheckDigits.mod10(f1) + f2 + CheckDigits.mod10(f2) + f3 + CheckDigits.mod10(f3)
                + barcode.charAt(4) + barcode.substring(5, 19);
    }

    /** 48-digit linha: '8', segment, valueId (6-9), general DV, 11-digit value, 29 zeros. */
    public static String arrecadacaoLinha(char segment, char valueId, long cents) {
        boolean mod10 = valueId == '6' || valueId == '7';
        String withoutDv = "8" + segment + valueId + String.format("%011d", cents) + "0".repeat(29);
        String barcode = withoutDv.substring(0, 3) + dv(withoutDv, mod10) + withoutDv.substring(3);
        StringBuilder linha = new StringBuilder();
        for (int i = 0; i < 4; i++) {
            String block = barcode.substring(i * 11, i * 11 + 11);
            linha.append(block).append(dv(block, mod10));
        }
        return linha.toString();
    }

    private static int dv(String digits, boolean mod10) {
        return mod10 ? CheckDigits.mod10(digits) : CheckDigits.mod11Arrecadacao(digits);
    }
}
