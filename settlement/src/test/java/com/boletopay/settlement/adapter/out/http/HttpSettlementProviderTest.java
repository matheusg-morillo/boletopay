package com.boletopay.settlement.adapter.out.http;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.boletopay.settlement.config.SettlementProperties;
import com.boletopay.settlement.domain.SettlementUnavailableException;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

class HttpSettlementProviderTest {

  private HttpServer server;

  @AfterEach
  void stop() {
    if (server != null) {
      server.stop(0);
    }
  }

  private HttpSettlementProvider providerAnswering(int status, String body) throws IOException {
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext("/", ex -> {
      ex.getRequestBody().readAllBytes();
      byte[] bytes = body.getBytes();
      ex.getResponseHeaders().add("Content-Type", "application/json");
      ex.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
      if (bytes.length > 0) {
        ex.getResponseBody().write(bytes);
      }
      ex.close();
    });
    server.start();
    SettlementProperties props = new Binder(new MapConfigurationPropertySource(
        Map.of("settlement.base-url", "http://localhost:" + server.getAddress().getPort())))
        .bind("settlement", SettlementProperties.class).get();
    return new HttpSettlementProvider(props);
  }

  @Test
  void acceptedPostReturnsNormally() throws IOException {
    var provider = providerAnswering(202, "");
    assertThatCode(() -> provider.settle("stl-1", 100)).doesNotThrowAnyException();
  }

  @ParameterizedTest
  @ValueSource(ints = { 200, 400, 404, 429, 503 })
  void anyOtherAnswerToThePostIsUnavailable(int status) throws IOException {
    var provider = providerAnswering(status, "");
    assertThatThrownBy(() -> provider.settle("stl-1", 100)).isInstanceOf(SettlementUnavailableException.class);
  }

  @ParameterizedTest
  @ValueSource(ints = { 400, 404, 503 })
  void errorAnswerToQueryOrCancelIsUnavailable(int status) throws IOException {
    var provider = providerAnswering(status, "");
    assertThatThrownBy(() -> provider.query("stl-1")).isInstanceOf(SettlementUnavailableException.class);
    assertThatThrownBy(() -> provider.cancel("stl-1")).isInstanceOf(SettlementUnavailableException.class);
  }

  @Test
  void undecodableBodyIsUnavailable() throws IOException {
    var provider = providerAnswering(200, "<html>not json</html>");
    assertThatThrownBy(() -> provider.query("stl-1")).isInstanceOf(SettlementUnavailableException.class);
    assertThatThrownBy(() -> provider.cancel("stl-1")).isInstanceOf(SettlementUnavailableException.class);
  }
}
