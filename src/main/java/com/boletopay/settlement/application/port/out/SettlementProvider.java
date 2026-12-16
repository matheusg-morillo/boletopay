package com.boletopay.settlement.application.port.out;

import com.boletopay.settlement.domain.CancelResult;
import com.boletopay.settlement.domain.QueryResult;

public interface SettlementProvider {
    void settle(String key, long amountCents);

    QueryResult query(String key);

    CancelResult cancel(String key);
}
