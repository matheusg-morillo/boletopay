package com.boletopay.support;

import java.util.List;

/**
 * Demo boletos generated with BoletoTestFactory (bank 341, due 2030-12-31 =
 * factor 3138).
 */
public final class DemoBoletos {
  public static final String HAPPY_150_00 = "34190000090000000000000000000000931380000015000";
  /** Arrecadacao, segment 8, value identifier 6 (mod10, monetary), 89,90. */
  public static final String ARRECADACAO_89_90 = "886700000005899000000005000000000000000000000000";

  public static final List<String> ALL = List.of(HAPPY_150_00, ARRECADACAO_89_90);

  private DemoBoletos() {
  }
}
