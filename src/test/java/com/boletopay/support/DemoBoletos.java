package com.boletopay.support;

/** Demo boletos generated with BoletoTestFactory (bank 341, due 2026-12-31 = factor 1677). Cents encode the demo scenario. */
public final class DemoBoletos {
    public static final String HAPPY_150_00 = "34190000090000000000000000000000416770000015000";
    public static final String REJECT_150_66 = "34190000090000000000000000000000616770000015066";
    public static final String PARK_150_77 = "34190000090000000000000000000000116770000015077";
    public static final String RESEND_150_88 = "34190000090000000000000000000000316770000015088";
    public static final String RETRY_150_99 = "34190000090000000000000000000000716770000015099";
    /** Arrecadacao, segment 8, value identifier 6 (mod10, monetary), 89,90. */
    public static final String ARRECADACAO_89_90 = "886700000005899000000005000000000000000000000000";

    private DemoBoletos() {}
}
