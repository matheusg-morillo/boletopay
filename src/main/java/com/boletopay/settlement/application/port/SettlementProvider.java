package com.boletopay.settlement.application.port;

import com.boletopay.settlement.domain.CancelResult;
import com.boletopay.settlement.domain.QueryResult;
import com.boletopay.settlement.domain.SettleResult;

public interface SettlementProvider {
    SettleResult settle(String key, long amountCents);

    QueryResult query(String key);

    CancelResult cancel(String key);
}
