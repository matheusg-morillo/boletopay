package com.boletopay.mockprovider;

/** How the mock answers the next settle requests, for every payment, until it is changed. */
public enum MockSettlementMode {
  /** Accepts the request, which resolves to SETTLED. */
  SETTLE,
  /** Accepts the request, which resolves to REJECTED. */
  REJECT,
  /** Accepts the request, which resolves to SETTLED, but the answer comes after the client gave up. */
  LOSE_RESPONSE,
  /** Accepts the request, which resolves to SETTLED, but no call is answered in time: settle, query or cancel. */
  NO_RESPONSE
}
