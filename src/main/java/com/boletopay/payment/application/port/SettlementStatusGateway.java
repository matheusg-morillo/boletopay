package com.boletopay.payment.application.port;

/** What reconciliation asks the settlement side. Both calls throw {@link SettlementUnreachableException}. */
public interface SettlementStatusGateway {

    SettlementStatus query(String key);

    CancelOutcome cancel(String key);
}
