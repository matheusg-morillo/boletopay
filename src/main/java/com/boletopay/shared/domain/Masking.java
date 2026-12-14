package com.boletopay.shared.domain;

public final class Masking {

    private Masking() {}

    /** "****" plus the last 4 characters; fully masked when null or shorter than 4. */
    public static String barcode(String code) {
        if (code == null || code.length() < 4) {
            return "****";
        }
        return "****" + code.substring(code.length() - 4);
    }
}
