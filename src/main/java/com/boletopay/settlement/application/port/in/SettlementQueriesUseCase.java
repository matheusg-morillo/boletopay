package com.boletopay.settlement.application.port.in;

public interface SettlementQueriesUseCase {

    enum QueryOutcome {
        SETTLED, REJECTED, IN_FLIGHT, NEVER_SEEN
    }

    enum CancelOutcome {
        CANCELLED, ALREADY_SETTLED, ALREADY_REJECTED, IN_FLIGHT
    }

    /** @throws SettlementQueryUnavailableException when the settlement system cannot answer */
    QueryOutcome query(String key);

    /** @throws SettlementQueryUnavailableException when the settlement system cannot answer */
    CancelOutcome cancel(String key);
}
