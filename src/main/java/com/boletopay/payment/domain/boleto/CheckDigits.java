package com.boletopay.payment.domain.boleto;

/** FEBRABAN check-digit arithmetic. Inputs must be digit-only strings. */
public final class CheckDigits {

    private CheckDigits() {}

    /** Modulo 10: weights 2,1 from the right, product digits summed, dv = (10 - sum % 10) % 10. */
    public static int mod10(String digits) {
        int sum = 0;
        for (int i = 0; i < digits.length(); i++) {
            int product = digitAt(digits, i) * (((digits.length() - 1 - i) % 2 == 0) ? 2 : 1);
            sum += product / 10 + product % 10;
        }
        return (10 - sum % 10) % 10;
    }

    /** General DV of a bank titulo: modulo 11, results 0, 10 and 11 become 1. */
    public static int mod11BankTitulo(String digits) {
        int dv = 11 - mod11Sum(digits) % 11;
        return (dv == 0 || dv == 10 || dv == 11) ? 1 : dv;
    }

    /** Arrecadacao (3rd digit 8 or 9): modulo 11, remainder 0 or 1 gives 0, otherwise 11 - remainder. */
    public static int mod11Arrecadacao(String digits) {
        int remainder = mod11Sum(digits) % 11;
        return (remainder == 0 || remainder == 1) ? 0 : 11 - remainder;
    }

    private static int mod11Sum(String digits) {
        int sum = 0;
        for (int i = 0; i < digits.length(); i++) {
            int weight = 2 + (digits.length() - 1 - i) % 8;
            sum += digitAt(digits, i) * weight;
        }
        return sum;
    }

    private static int digitAt(String digits, int index) {
        char c = digits.charAt(index);
        if (c < '0' || c > '9') {
            throw new IllegalArgumentException("Not a digit at index " + index + ": " + c);
        }
        return c - '0';
    }
}
