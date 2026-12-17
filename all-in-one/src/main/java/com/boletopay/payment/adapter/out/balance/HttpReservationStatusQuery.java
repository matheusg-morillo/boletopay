package com.boletopay.payment.adapter.out.balance;

import com.boletopay.payment.application.port.out.ReservationStatusQuery;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Component;

@Component
public class HttpReservationStatusQuery implements ReservationStatusQuery {

  private final BalanceHttpClient balance;

  public HttpReservationStatusQuery(BalanceHttpClient balance) {
    this.balance = balance;
  }

  @Override
  public Optional<String> statusOf(UUID sagaId) {
    return balance.reservationStatus(sagaId);
  }
}
