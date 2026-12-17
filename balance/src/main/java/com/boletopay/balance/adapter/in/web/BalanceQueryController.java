package com.boletopay.balance.adapter.in.web;

import com.boletopay.balance.application.port.in.BalanceQueriesUseCase;
import io.swagger.v3.oas.annotations.Hidden;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Internal queries for the payment service. Not part of the public API. */
@Hidden
@RestController
@RequestMapping("/internal")
public class BalanceQueryController {

  private final BalanceQueriesUseCase queries;

  public BalanceQueryController(BalanceQueriesUseCase queries) {
    this.queries = queries;
  }

  @GetMapping("/accounts/{id}")
  public ResponseEntity<Void> account(@PathVariable String id) {
    return queries.accountExists(id) ? ResponseEntity.noContent().build() : ResponseEntity.notFound().build();
  }

  @GetMapping("/reservations/{sagaId}")
  public ResponseEntity<Map<String, String>> reservation(@PathVariable UUID sagaId) {
    return queries.visibleReservationStatus(sagaId)
        .map(status -> ResponseEntity.ok(Map.of("status", status)))
        .orElseGet(() -> ResponseEntity.notFound().build());
  }
}
