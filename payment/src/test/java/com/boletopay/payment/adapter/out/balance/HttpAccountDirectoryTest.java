package com.boletopay.payment.adapter.out.balance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import com.boletopay.payment.application.port.in.BalanceUnavailableException;
import com.boletopay.payment.config.BalanceClientProperties;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class HttpAccountDirectoryTest {

  private ServerSocket silent;
  private HttpServer server;

  @AfterEach
  void cleanUp() throws IOException {
    if (silent != null) {
      silent.close();
    }
    if (server != null) {
      server.stop(0);
    }
  }

  private static HttpAccountDirectory directory(int port, Duration readTimeout) {
    return new HttpAccountDirectory(new BalanceHttpClient(
        new BalanceClientProperties("http://localhost:" + port, Duration.ofMillis(500), readTimeout)));
  }

  @Test
  void closedPortIsUnavailable() throws IOException {
    int port;
    try (ServerSocket s = new ServerSocket(0)) {
      port = s.getLocalPort();
    }
    assertTimeoutPreemptively(Duration.ofSeconds(3), () -> assertThatThrownBy(
        () -> directory(port, Duration.ofSeconds(1)).exists("ACC-1"))
        .isInstanceOf(BalanceUnavailableException.class));
  }

  @Test
  void silentServerTimesOut() throws IOException {
    silent = new ServerSocket(0);
    Thread acceptor = Thread.ofVirtual().start(() -> {
      try {
        silent.accept();
        Thread.sleep(5_000);
      } catch (Exception ignored) {
      }
    });
    var dir = directory(silent.getLocalPort(), Duration.ofMillis(200));
    assertTimeoutPreemptively(Duration.ofSeconds(1), () -> assertThatThrownBy(() -> dir.exists("ACC-1"))
        .isInstanceOf(BalanceUnavailableException.class));
    acceptor.interrupt();
  }

  @Test
  void serverErrorIsUnavailable() throws IOException {
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext("/", ex -> {
      ex.sendResponseHeaders(500, -1);
      ex.close();
    });
    server.start();
    var client = new BalanceHttpClient(new BalanceClientProperties(
        "http://localhost:" + server.getAddress().getPort(), Duration.ofMillis(500), Duration.ofSeconds(1)));
    assertThatThrownBy(() -> client.accountExists("ACC-1")).isInstanceOf(BalanceUnavailableException.class);
    assertThatThrownBy(() -> client.reservationStatus(UUID.randomUUID()))
        .isInstanceOf(BalanceUnavailableException.class);
  }

  @Test
  void notFoundMeansAbsent() throws IOException {
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext("/", ex -> {
      ex.sendResponseHeaders(404, -1);
      ex.close();
    });
    server.start();
    var client = new BalanceHttpClient(new BalanceClientProperties(
        "http://localhost:" + server.getAddress().getPort(), Duration.ofMillis(500), Duration.ofSeconds(1)));
    assertThat(client.accountExists("ACC-1")).isFalse();
    assertThat(client.reservationStatus(UUID.randomUUID())).isEmpty();
  }

  @Test
  void okAnswersAreParsed() throws IOException {
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext("/internal/accounts/", ex -> {
      ex.sendResponseHeaders(204, -1);
      ex.close();
    });
    server.createContext("/internal/reservations/", ex -> {
      byte[] body = "{\"status\":\"HELD\"}".getBytes();
      ex.getResponseHeaders().add("Content-Type", "application/json");
      ex.sendResponseHeaders(200, body.length);
      ex.getResponseBody().write(body);
      ex.close();
    });
    server.start();
    var client = new BalanceHttpClient(new BalanceClientProperties(
        "http://localhost:" + server.getAddress().getPort(), Duration.ofMillis(500), Duration.ofSeconds(1)));
    assertThat(client.accountExists("ACC-1")).isTrue();
    assertThat(client.reservationStatus(UUID.randomUUID())).contains("HELD");
  }
  @Test
  void clientErrorOtherThanNotFoundIsUnavailable() throws IOException {
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext("/", ex -> {
      ex.sendResponseHeaders(400, -1);
      ex.close();
    });
    server.start();
    var client = new BalanceHttpClient(new BalanceClientProperties(
        "http://localhost:" + server.getAddress().getPort(), Duration.ofMillis(500), Duration.ofSeconds(1)));
    assertThatThrownBy(() -> client.accountExists("ACC-1"))
        .isInstanceOf(BalanceUnavailableException.class).hasCauseInstanceOf(Exception.class);
    assertThatThrownBy(() -> client.reservationStatus(UUID.randomUUID()))
        .isInstanceOf(BalanceUnavailableException.class).hasCauseInstanceOf(Exception.class);
  }

  @Test
  void undecodableReservationBodyIsUnavailable() throws IOException {
    server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    server.createContext("/internal/reservations/", ex -> {
      byte[] body = "<html>not json</html>".getBytes();
      ex.getResponseHeaders().add("Content-Type", "application/json");
      ex.sendResponseHeaders(200, body.length);
      ex.getResponseBody().write(body);
      ex.close();
    });
    server.start();
    var client = new BalanceHttpClient(new BalanceClientProperties(
        "http://localhost:" + server.getAddress().getPort(), Duration.ofMillis(500), Duration.ofSeconds(1)));
    assertThatThrownBy(() -> client.reservationStatus(UUID.randomUUID()))
        .isInstanceOf(BalanceUnavailableException.class).hasCauseInstanceOf(Exception.class);
  }
}
