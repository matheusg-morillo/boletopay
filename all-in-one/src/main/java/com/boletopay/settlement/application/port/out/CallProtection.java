package com.boletopay.settlement.application.port.out;

import java.util.function.Supplier;

/**
 * Guards calls to the settlement system. Throws SettlementUnavailableException
 * when the call fails or the circuit is open.
 */
public interface CallProtection {
  <T> T protect(Supplier<T> call);
}
