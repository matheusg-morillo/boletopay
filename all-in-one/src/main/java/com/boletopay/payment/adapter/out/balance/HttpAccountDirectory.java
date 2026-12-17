package com.boletopay.payment.adapter.out.balance;

import com.boletopay.payment.application.port.out.AccountDirectory;
import org.springframework.stereotype.Component;

@Component
public class HttpAccountDirectory implements AccountDirectory {

  private final BalanceHttpClient balance;

  public HttpAccountDirectory(BalanceHttpClient balance) {
    this.balance = balance;
  }

  @Override
  public boolean exists(String accountId) {
    return balance.accountExists(accountId);
  }
}
