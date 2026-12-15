package com.boletopay.settlement.application.service;

import com.boletopay.settlement.application.port.out.SettlementProvider;
import com.boletopay.settlement.application.port.in.SettlementQueriesUseCase;
import com.boletopay.settlement.domain.CancelResult;
import com.boletopay.settlement.domain.QueryResult;
import org.springframework.stereotype.Service;

/** Unprotected passthrough to the provider, as reconciliation uses it. */
@Service
public class SettlementQueriesService implements SettlementQueriesUseCase {

    private final SettlementProvider provider;

    public SettlementQueriesService(SettlementProvider provider) {
        this.provider = provider;
    }

    @Override
    public QueryResult query(String key) {
        return provider.query(key);
    }

    @Override
    public CancelResult cancel(String key) {
        return provider.cancel(key);
    }
}
