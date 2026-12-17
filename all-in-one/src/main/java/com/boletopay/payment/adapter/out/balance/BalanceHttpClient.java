package com.boletopay.payment.adapter.out.balance;

import com.boletopay.payment.application.port.in.BalanceUnavailableException;
import com.boletopay.payment.config.BalanceClientProperties;
import java.net.http.HttpClient;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

/**
 * Calls the balance service's internal endpoints. Any I/O error, timeout or 5xx
 * is {@link BalanceUnavailableException}; a 404 is an absent answer.
 */
@Component
public class BalanceHttpClient {

  private final RestClient http;

  public BalanceHttpClient(BalanceClientProperties props) {
    JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(
        HttpClient.newBuilder().connectTimeout(props.connectTimeout()).build());
    factory.setReadTimeout(props.readTimeout());
    this.http = RestClient.builder()
        .baseUrl(props.baseUrl())
        .requestFactory(factory)
        .defaultStatusHandler(status -> status.is5xxServerError(), (req, res) -> {
          throw new BalanceUnavailableException("Balance answered " + res.getStatusCode(), null);
        })
        .defaultStatusHandler(status -> status.value() == 404, (req, res) -> {
        })
        .build();
  }

  public boolean accountExists(String id) {
    try {
      return http.get().uri("/internal/accounts/{id}", id).retrieve().toBodilessEntity()
          .getStatusCode().value() == 204;
    } catch (ResourceAccessException e) {
      throw unreachable(e);
    }
  }

  public Optional<String> reservationStatus(UUID sagaId) {
    try {
      var res = http.get().uri("/internal/reservations/{id}", sagaId).retrieve().toEntity(Map.class);
      if (res.getStatusCode().value() == 404 || res.getBody() == null || res.getBody().get("status") == null) {
        return Optional.empty();
      }
      return Optional.of(String.valueOf(res.getBody().get("status")));
    } catch (ResourceAccessException e) {
      throw unreachable(e);
    }
  }

  private static BalanceUnavailableException unreachable(Exception e) {
    return new BalanceUnavailableException("Balance unreachable or timed out", e);
  }
}
