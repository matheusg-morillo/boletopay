package com.boletopay.shared.messaging;

public final class Topics {
  public static final String PAYMENT_COMMANDS = "payment.commands";
  public static final String BALANCE_COMMANDS = "balance.commands";
  public static final String SETTLEMENT_COMMANDS = "settlement.commands";
  public static final String PAYMENT_EVENTS = "payment.events";
  public static final String DLQ = "payment.dlq";

  private Topics() {
  }

  public static String of(SagaMessage m) {
    return switch (m) {
      case SagaMessage.SettlementCommand x -> SETTLEMENT_COMMANDS;
      case SagaMessage.ValidationCommand x -> PAYMENT_COMMANDS;
      case SagaMessage.BalanceCommand x -> BALANCE_COMMANDS;
      case SagaMessage.Event x -> PAYMENT_EVENTS;
    };
  }
}
