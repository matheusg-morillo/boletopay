package com.boletopay.settlement.application;

import com.boletopay.settlement.application.port.SettlementProvider;
import com.boletopay.settlement.domain.CancelResult;
import com.boletopay.settlement.domain.QueryResult;
import org.springframework.stereotype.Service;

/** Unprotected passthrough to the provider, as reconciliation uses it. */
@Service
public class SettlementQueries {

    private final SettlementProvider provider;

    public SettlementQueries(SettlementProvider provider) {
        this.provider = provider;
    }

    public QueryResult query(String key) {
        return provider.query(key);
    }

    public CancelResult cancel(String key) {
        return provider.cancel(key);
    }
}
