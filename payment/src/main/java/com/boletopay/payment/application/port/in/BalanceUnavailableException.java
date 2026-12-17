package com.boletopay.payment.application.port.in;

/**
 * The balance service could not answer: unreachable, timed out or failing. Lives
 * in {@code port.in} so the web adapter may map it.
 */
public class BalanceUnavailableException extends RuntimeException {

  public BalanceUnavailableException(String message, Throwable cause) {
    super(message, cause);
  }
}
