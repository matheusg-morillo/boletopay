package com.boletopay.settlement;

public interface SettlementClient {
    SettleResult settle(String key, long amountCents);

    QueryResult query(String key);

    CancelResult cancel(String key);
}
