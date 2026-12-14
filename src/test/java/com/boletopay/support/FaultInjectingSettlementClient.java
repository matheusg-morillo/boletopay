package com.boletopay.support;

import com.boletopay.settlement.CancelResult;
import com.boletopay.settlement.HttpSettlementClient;
import com.boletopay.settlement.QueryResult;
import com.boletopay.settlement.SettleResult;
import com.boletopay.settlement.SettlementClient;
import com.boletopay.settlement.SettlementUnavailableException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class FaultInjectingSettlementClient implements SettlementClient {

    public final AtomicBoolean unreachable = new AtomicBoolean(false);
    public final ConcurrentHashMap<String, AtomicInteger> queryCallsByKey = new ConcurrentHashMap<>();
    /** A query for a key with a gate blocks until the gate opens (capped at 30s so a failed test cannot hang). */
    public final ConcurrentHashMap<String, CountDownLatch> queryGates = new ConcurrentHashMap<>();

    private final HttpSettlementClient delegate;

    public FaultInjectingSettlementClient(HttpSettlementClient delegate) {
        this.delegate = delegate;
    }

    @Override
    public SettleResult settle(String key, long amountCents) {
        failIfUnreachable();
        return delegate.settle(key, amountCents);
    }

    @Override
    public QueryResult query(String key) {
        queryCallsByKey.computeIfAbsent(key, k -> new AtomicInteger()).incrementAndGet();
        CountDownLatch gate = queryGates.get(key);
        if (gate != null) {
            try {
                gate.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        failIfUnreachable();
        return delegate.query(key);
    }

    @Override
    public CancelResult cancel(String key) {
        failIfUnreachable();
        return delegate.cancel(key);
    }

    private void failIfUnreachable() {
        if (unreachable.get()) {
            throw new SettlementUnavailableException("Injected: settlement unreachable");
        }
    }
}
