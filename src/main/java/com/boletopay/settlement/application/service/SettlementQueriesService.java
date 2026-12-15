package com.boletopay.settlement.application.service;

import com.boletopay.settlement.application.port.in.SettlementQueriesUseCase;
import com.boletopay.settlement.application.port.in.SettlementQueryUnavailableException;
import com.boletopay.settlement.application.port.out.SettlementProvider;
import com.boletopay.settlement.domain.SettlementUnavailableException;
import org.springframework.stereotype.Service;

/** Unprotected passthrough to the provider, as reconciliation uses it. */
@Service
public class SettlementQueriesService implements SettlementQueriesUseCase {

    private final SettlementProvider provider;

    public SettlementQueriesService(SettlementProvider provider) {
        this.provider = provider;
    }

    @Override
    public QueryOutcome query(String key) {
        try {
            return QueryOutcome.valueOf(provider.query(key).name());
        } catch (SettlementUnavailableException e) {
            throw new SettlementQueryUnavailableException(e.getMessage(), e);
        }
    }

    @Override
    public CancelOutcome cancel(String key) {
        try {
            return CancelOutcome.valueOf(provider.cancel(key).name());
        } catch (SettlementUnavailableException e) {
            throw new SettlementQueryUnavailableException(e.getMessage(), e);
        }
    }
}
