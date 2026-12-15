package com.boletopay.settlement.application.port.in;

import com.boletopay.settlement.domain.CancelResult;
import com.boletopay.settlement.domain.QueryResult;

public interface SettlementQueriesUseCase {

    QueryResult query(String key);

    CancelResult cancel(String key);
}
