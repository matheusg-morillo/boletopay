package com.boletopay.balance.adapter.in.web;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.balance.application.port.in.ReserveBalanceUseCase;
import com.boletopay.shared.messaging.SagaMessage.ReserveBalance;
import com.boletopay.support.IntegrationTest;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatusCode;
import org.springframework.web.client.RestClient;

class BalanceQueryControllerIT extends IntegrationTest {

  @Autowired
  ReserveBalanceUseCase reserveBalance;

  private final RestClient http = RestClient.builder()
      .baseUrl("http://localhost:" + PORT)
      .defaultStatusHandler(HttpStatusCode::isError, (req, res) -> {
      })
      .build();

  @Test
  void knownAccountIs204() {
    var res = http.get().uri("/internal/accounts/{id}", newAccount(1)).retrieve().toBodilessEntity();
    assertThat(res.getStatusCode().value()).isEqualTo(204);
  }

  @Test
  void unknownAccountIs404() {
    var res = http.get().uri("/internal/accounts/{id}", "ACC-nope").retrieve().toBodilessEntity();
    assertThat(res.getStatusCode().value()).isEqualTo(404);
  }

  @Test
  void heldReservationIs200WithStatus() {
    UUID id = UUID.randomUUID();
    reserveBalance.reserve(new ReserveBalance(id, newAccount(100_000), 15_000));
    var res = http.get().uri("/internal/reservations/{id}", id).retrieve().toEntity(String.class);
    assertThat(res.getStatusCode().value()).isEqualTo(200);
    assertThat(res.getBody()).contains("\"status\":\"HELD\"");
  }

  @Test
  void declinedReservationIs404() {
    UUID id = UUID.randomUUID();
    reserveBalance.reserve(new ReserveBalance(id, newAccount(100), 15_000));
    var res = http.get().uri("/internal/reservations/{id}", id).retrieve().toBodilessEntity();
    assertThat(res.getStatusCode().value()).isEqualTo(404);
  }

  @Test
  void unknownReservationIs404() {
    var res = http.get().uri("/internal/reservations/{id}", UUID.randomUUID()).retrieve().toBodilessEntity();
    assertThat(res.getStatusCode().value()).isEqualTo(404);
  }
}
