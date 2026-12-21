package com.boletopay;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Starts the mock-settlement service on its own: its context, its database and nothing from the other
 * services.
 */
@SpringBootTest(classes = MockSettlementServiceApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MockSettlementServiceIT {

  private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

  static {
    POSTGRES.start();
  }

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
  }

  @Autowired
  TestRestTemplate http;

  @Autowired
  JdbcTemplate jdbc;

  @Test
  void startsAloneAndIsHealthy() {
    ResponseEntity<String> health = http.getForEntity("/actuator/health", String.class);
    assertThat(health.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(health.getBody()).isEqualTo("{\"status\":\"UP\"}");

    assertThat(jdbc.queryForList(
        "SELECT version FROM flyway_schema_history WHERE success ORDER BY installed_rank", String.class))
        .containsExactly("400", "401");
  }

  @Test
  void modeIsChangedThroughTheApi() {
    assertThat(http.getForObject("/mock-settlement/mode", String.class)).isEqualTo("{\"mode\":\"SETTLE\"}");
    try {
      http.put("/mock-settlement/mode?mode=REJECT", null);
      assertThat(http.getForObject("/mock-settlement/mode", String.class)).isEqualTo("{\"mode\":\"REJECT\"}");

      ResponseEntity<String> unknown = http.exchange("/mock-settlement/mode?mode=NOPE", HttpMethod.PUT, null,
          String.class);
      assertThat(unknown.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
      assertThat(http.getForObject("/mock-settlement/mode", String.class)).isEqualTo("{\"mode\":\"REJECT\"}");
    } finally {
      http.put("/mock-settlement/mode?mode=SETTLE", null);
    }
  }

  @Test
  void swaggerShowsOnlyTheMode() {
    assertThat(http.getForObject("/v3/api-docs", String.class))
        .contains("/mock-settlement/mode", "LOSE_RESPONSE", "NO_RESPONSE")
        .doesNotContain("/mock-settlement/settlements");
    assertThat(http.getForEntity("/swagger-ui/index.html", String.class).getStatusCode()).isEqualTo(HttpStatus.OK);
  }
}
