package com.boletopay;

import static org.assertj.core.api.Assertions.assertThat;

import com.boletopay.shared.adapter.out.outbox.OutboxDispatcher;
import com.boletopay.support.IntegrationTest;
import com.boletopay.support.PausableOutboxPoller;
import java.time.Clock;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaAdmin;

class ApplicationContextIT extends IntegrationTest {
  @Autowired
  JdbcTemplate jdbc;
  @Autowired
  KafkaAdmin admin;
  @Autowired
  ApplicationContext context;
  @Autowired
  Environment env;

  @Test
  void connectsToPostgresAndKafka() throws Exception {
    assertThat(jdbc.queryForObject("select 1", Integer.class)).isEqualTo(1);
    assertThat(admin.clusterId()).isNotBlank();
  }

  @Test
  void appliesEveryModuleMigrationInOrder() {
    assertThat(jdbc.queryForList(
        "SELECT version FROM flyway_schema_history WHERE success ORDER BY installed_rank", String.class))
        .containsExactly("1", "100", "200", "400", "401");
  }

  /**
   * The service application classes are on this classpath too, but excluded from the scan: their beans (and
   * mock-settlement's own Clock) must not show up twice.
   */
  @Test
  void oneOfEachSingleton() {
    assertThat(context.getBeanNamesForType(Clock.class)).containsExactlyInAnyOrder("clock", "mutableClock");
    assertThat(context.getBeanNamesForType(OutboxDispatcher.class)).hasSize(1);
    assertThat(context.getBeanNamesForType(PausableOutboxPoller.class)).hasSize(1);
  }

  /**
   * Every service jar on this classpath carries an application.yml too. This one must win: no service's
   * name, and payment calls balance in this same process.
   */
  @Test
  void usesItsOwnConfiguration() {
    assertThat(env.getProperty("spring.application.name"))
        .isNotIn("payment", "balance", "settlement", "mock-settlement");
    assertThat(env.getProperty("payment.balance.base-url")).isEqualTo("http://localhost:" + PORT);
  }
}
