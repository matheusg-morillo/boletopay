package com.boletopay.balance.application.port.out;

public interface AccountRepository {

  /**
   * Debits only when the balance covers the amount. Returns true when a row
   * changed.
   */
  boolean debitIfSufficient(String accountId, long cents);

  void credit(String accountId, long cents);

  boolean exists(String accountId);
}
