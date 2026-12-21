package com.boletopay.support;

import static org.awaitility.Awaitility.await;

import com.boletopay.BoletoPayApplication;
import com.boletopay.mockprovider.MockSettlementMode;
import com.boletopay.mockprovider.MockSettlementStore;
import com.boletopay.payment.application.port.in.ReconcileSettlementsUseCase;
import com.boletopay.payment.application.port.out.SagaRepository;
import com.boletopay.payment.domain.saga.SagaState;
import com.boletopay.shared.adapter.out.outbox.OutboxDispatcher;
import com.boletopay.settlement.adapter.out.http.SettlementResilience;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

// Named explicitly: every service module's own application class is on this classpath too.
@SpringBootTest(classes = BoletoPayApplication.class, webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT)
@ActiveProfiles("test")
@Import(TestClockConfig.class)
public abstract class IntegrationTest {

  public static final int PORT = freePort();

  private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");
  private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.7.1");

  static {
    POSTGRES.start();
    KAFKA.start();
  }

  @Autowired
  protected MutableClock clock;

  @Autowired
  private JdbcTemplate testJdbc;

  @Autowired
  protected FaultInjectingSettlementProvider faults;

  @Autowired
  protected MockSettlementStore mockSettlement;

  @Autowired
  protected FaultInjectingAccountDirectory accountFaults;

  @Autowired
  protected SettlementResilience resilience;

  @Autowired
  protected OutboxDispatcher dispatcher;

  @Autowired
  protected PausableOutboxPoller poller;

  @Autowired
  protected FaultInjectingEventPublisher publisherFaults;

  @Autowired
  private ReconcileSettlementsUseCase reconciler;

  @Autowired
  private SagaRepository sagaStore;

  @BeforeEach
  void resetSharedFaultState() {
    resilience.circuitBreaker().reset();
    faults.unreachable.set(false);
    mockSettlement.mode(MockSettlementMode.SETTLE);
    accountFaults.unavailable.set(false);
    faults.queryGates.values().forEach(java.util.concurrent.CountDownLatch::countDown);
    faults.queryGates.clear();
    poller.resume();
    publisherFaults.reset();
  }

  protected String newAccount(long cents) {
    String id = "ACC-" + UUID.randomUUID();
    testJdbc.update("INSERT INTO account (id, balance_cents) VALUES (?, ?)", id, cents);
    return id;
  }

  protected long balanceOf(String accountId) {
    return testJdbc.queryForObject("SELECT balance_cents FROM account WHERE id = ?", Long.class, accountId);
  }

  /**
   * Stands in for the disabled background scheduler: each pass moves the clock 2s
   * (the poll interval) and runs one
   * reconciliation pass, until the saga reaches {@code state}. The clock stays
   * put while the saga is in
   * RESERVED_BALANCE, so a slow Kafka hop cannot time out a SettlePayment that
   * settlement is about to accept.
   */
  protected void driveUntil(UUID sagaId, SagaState state) {
    await().atMost(Duration.ofSeconds(30)).until(() -> {
      SagaState current = sagaStore.findById(sagaId).orElseThrow().state();
      if (current == state) {
        return true;
      }
      if (current != SagaState.RESERVED_BALANCE) {
        clock.advance(Duration.ofSeconds(2));
      }
      reconciler.runOnce();
      return sagaStore.findById(sagaId).orElseThrow().state() == state;
    });
  }

  /**
   * With the poller paused, dispatches the outbox by hand until this saga's
   * BalanceReserved is published, then
   * stops. The SettlePayment it triggers is appended only after that, so it stays
   * PENDING.
   */
  protected void dispatchUntilBalanceReserved(UUID sagaId) {
    await().atMost(Duration.ofSeconds(30)).until(() -> {
      Integer published = testJdbc.queryForObject("""
          SELECT count(*) FROM outbox
          WHERE saga_id = ? AND message_type = 'BalanceReserved' AND status = 'PUBLISHED'""",
          Integer.class, sagaId);
      if (published > 0) {
        return true;
      }
      dispatcher.dispatchOnce();
      return false;
    });
  }

  protected KafkaContainer kafka() {
    return KAFKA;
  }

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    registry.add("spring.datasource.username", POSTGRES::getUsername);
    registry.add("spring.datasource.password", POSTGRES::getPassword);
    registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    registry.add("server.port", () -> PORT);
    registry.add("payment.balance.base-url", () -> "http://localhost:" + PORT);
    registry.add("settlement.base-url", () -> "http://localhost:" + PORT + "/mock-settlement");
  }

  private static int freePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
