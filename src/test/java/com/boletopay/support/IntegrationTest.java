package com.boletopay.support;

import com.boletopay.shared.adapter.out.outbox.OutboxDispatcher;
import com.boletopay.settlement.adapter.out.http.SettlementResilience;
import java.io.IOException;
import java.net.ServerSocket;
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

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT)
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
    protected SettlementResilience resilience;

    @Autowired
    protected OutboxDispatcher dispatcher;

    @Autowired
    protected PausableOutboxPoller poller;

    @Autowired
    protected FaultInjectingEventPublisher publisherFaults;

    @BeforeEach
    void resetSharedFaultState() {
        resilience.circuitBreaker().reset();
        faults.unreachable.set(false);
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
