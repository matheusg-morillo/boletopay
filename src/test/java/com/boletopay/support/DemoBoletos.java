package com.boletopay.support;

import java.util.List;

/** Demo boletos generated with BoletoTestFactory (bank 341, due 2030-12-31 = factor 3138). Cents encode the demo scenario. */
public final class DemoBoletos {
    public static final String HAPPY_150_00 = "34190000090000000000000000000000931380000015000";
    public static final String REJECT_150_66 = "34190000090000000000000000000000131380000015066";
    public static final String PARK_150_77 = "34190000090000000000000000000000431380000015077";
    public static final String RESEND_150_88 = "34190000090000000000000000000000831380000015088";
    public static final String RETRY_150_99 = "34190000090000000000000000000000131380000015099";
    /** Arrecadacao, segment 8, value identifier 6 (mod10, monetary), 89,90. */
    public static final String ARRECADACAO_89_90 = "886700000005899000000005000000000000000000000000";

    public static final List<String> ALL = List.of(
            HAPPY_150_00, REJECT_150_66, PARK_150_77, RESEND_150_88, RETRY_150_99, ARRECADACAO_89_90);

    private DemoBoletos() {}
}
