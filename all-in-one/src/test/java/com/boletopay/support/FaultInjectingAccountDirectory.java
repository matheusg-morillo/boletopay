package com.boletopay.support;

import com.boletopay.payment.adapter.out.balance.HttpAccountDirectory;
import com.boletopay.payment.application.port.in.BalanceUnavailableException;
import com.boletopay.payment.application.port.out.AccountDirectory;
import java.util.concurrent.atomic.AtomicBoolean;

public class FaultInjectingAccountDirectory implements AccountDirectory {

  public final AtomicBoolean unavailable = new AtomicBoolean(false);

  private final HttpAccountDirectory delegate;

  public FaultInjectingAccountDirectory(HttpAccountDirectory delegate) {
    this.delegate = delegate;
  }

  @Override
  public boolean exists(String accountId) {
    if (unavailable.get()) {
      throw new BalanceUnavailableException("Injected: balance unavailable", null);
    }
    return delegate.exists(accountId);
  }
}
