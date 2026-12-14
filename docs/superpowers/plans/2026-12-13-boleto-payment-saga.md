# Boleto Payment SAGA Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Spring Boot service that inquires Brazilian boletos and pays them through an orchestrated SAGA over real Kafka, where settlement timeouts park and reconcile instead of compensating.

**Architecture:** One Spring Boot app containing a single-writer `SagaOrchestrator` (pure Postgres I/O), three Kafka participants (validation, balance, settlement), a polling outbox dispatcher, a reconciliation job, and an in-process HTTP mock of the settlement service. Postgres holds saga state, history, outbox, idempotency keys, ledger and the mock's own tables. Docker Compose runs Postgres 16, Kafka 3.7 (KRaft) and the app.

**Tech Stack:** Java 21, Spring Boot 3.3.x (Web, JDBC, Actuator, Validation), Spring for Apache Kafka, Flyway, PostgreSQL 16, Resilience4j 2.2, springdoc-openapi 2.5, logstash-logback-encoder, JUnit 5, AssertJ, Awaitility, Testcontainers 1.21.4+.

**Spec:** `docs/superpowers/specs/2025-12-12-boleto-payment-saga-design.md`. Read it fully before Task 1. Section numbers (§) below refer to it.

## Global Constraints

- Java 21. Spring Boot parent pinned to the latest `3.3.x` on Maven Central (no ranges, no SNAPSHOT).
- Postgres image `postgres:16-alpine`. Kafka image `apache/kafka:3.7.1`, KRaft, no ZooKeeper.
- Testcontainers `>= 1.21.4` (Docker Engine 29 rejects older clients). springdoc-openapi `2.5.0`. Resilience4j `2.2.0`.
- Maven wrapper committed. Nothing may assume Maven on PATH, including the Dockerfile.
- Root package `com.boletopay`. Unit tests `*Test` (surefire), integration tests `*IT` (failsafe). `./mvnw verify` runs both.
- Persistence is `JdbcTemplate`/`NamedParameterJdbcTemplate` with explicit SQL. No JPA.
- Time comes only from the injected `java.time.Clock` bean. SQL receives `now` as a parameter, never `now()`, so tests can move time.
- No `Thread.sleep` in test assertions. Wait with Awaitility.
- **One Spring test context for all ITs.** All test-only settings live in `src/test/resources/application-test.yml` (profile `test`). No `@TestPropertySource`, no `@MockBean` in ITs: each would start another context on the same fixed port. Behaviour that a test must switch (dispatcher on/off, settlement unreachable) is a runtime toggle on a bean.
- **IT isolation.** ITs share one database and broker, so each test creates its own account with `newAccount(cents)` and asserts only on its own sagas, keys and accounts. Seeded `ACC-001`/`ACC-002` are for the demo only.
- Only `SagaOrchestrator` writes the `saga` and `saga_transition` tables (§14.1).
- The settlement key is `"stl-" + sagaId` and is written in the same transaction as the `SettlePayment` outbox row (§14.2).
- Every component that emits a Kafka message does it through `OutboxWriter.append` inside its business transaction (§14.4). Nothing calls `KafkaTemplate` except `OutboxDispatcher`.
- Barcodes are logged only via `Masking.barcode(...)` (§14.6). Logs are JSON with `sagaId` in MDC.
- Topics: `payment.commands`, `settlement.commands`, `payment.events`, `payment.dlq`, 3 partitions each, key = saga id string.
- Timing defaults (§13): outbox poll 200ms; settlement timeout 2s; retry 3 attempts, 500ms ×2 ±20%; circuit 10-call window, 50%, minimum 5 calls, open 10s; reconciliation every 5s; `SETTLEMENT_SENT` staleness 30s; settlement window 30 min.
- Every commit message ends with the trailer `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **Arrecadação with position 3 = `7`/`9`** (reference quantity, not money). Expect inquiry to return the amount as `NOT_AVAILABLE` with a reason, and payment to answer 422 `AMOUNT_NOT_MONETARY`. Pinned in Task 3 and Task 7.
2. **Bank título with amount zero or due-date factor `0000`.** Expect inquiry to work with `dueDate` `NOT_AVAILABLE`, and payment to answer 422 `ZERO_AMOUNT`. Pinned in Task 3 and Task 7.
3. **`POST /payments` without an `Idempotency-Key` header, or with a blank one.** Expect 400 `MISSING_IDEMPOTENCY_KEY`, no saga created. Pinned in Task 7.
4. **Unknown `payerAccountId`.** Expect 422 `UNKNOWN_ACCOUNT` before any saga exists, not a saga that dies in `RESERVED_BALANCE`. Pinned in Task 7.
5. **Status for a non-existent or malformed `workflowId`.** Expect 404 `WORKFLOW_NOT_FOUND` and 400 `INVALID_WORKFLOW_ID`, not 500. Pinned in Task 7.

---

## File Structure

```
pom.xml, mvnw, mvnw.cmd, .mvn/wrapper/maven-wrapper.properties, .gitignore
Dockerfile, compose.yaml, smoke.sh, README.md
src/main/resources/
  application.yml, logback-spring.xml
  db/migration/V1__outbox.sql, V2__saga_and_ledger.sql, V3__mock_settlement.sql
src/main/java/com/boletopay/
  BoletoPayApplication.java
  config/        ClockConfig, KafkaConfig (topics, producer, consumer error handler)
  common/        Masking
  api/           ApiError, ApiException, ApiExceptionHandler
  boleto/        BoletoType, BoletoReason, InvalidBoletoException, CheckDigits, DueDates,
                 ParsedBoleto, BoletoParser, BoletoController, InquiryResponse,
                 BeneficiarioRegistry, MockBeneficiarioRegistry
  messaging/     SagaMessage (+ nested records), Topics, MessageCodec
  outbox/        OutboxWriter, OutboxDispatcher, OutboxProperties
  saga/          SagaState, Trigger, Effect, Transition, TransitionTable, Saga, SagaRepository,
                 IdempotencyRepository, SagaOrchestrator, SagaProperties, PaymentEventListener
  payment/       PaymentController, PaymentRequest, PaymentAccepted, PaymentStatusResponse
  ledger/        AccountRepository, ReservationRepository
  participant/   PaymentCommandListener, ValidationParticipant, BalanceParticipant,
                 SettlementCommandListener, SettlementParticipant, SettlementResilience
  settlement/    SettlementClient, HttpSettlementClient, SettleResult, QueryResult,
                 CancelResult, SettlementUnavailableException, SettlementProperties
  settlement/mock/ MockSettlementController, MockSettlementStore, MockSettlementProperties
  reconciliation/ ReconciliationJob, ReconciliationProperties
src/test/java/com/boletopay/
  support/       IntegrationTest, MutableClock, TestClockConfig, FaultInjectingSettlementClient,
                 RealBoletoSamples, DemoBoletos, BoletoTestFactory
  ...tests per task
```

---

### Task 1: Project skeleton, Compose infra, Testcontainers base

**Files:**
- Create: `.gitignore`, `mvnw`, `mvnw.cmd`, `.mvn/wrapper/maven-wrapper.properties`, `pom.xml`
- Create: `src/main/java/com/boletopay/BoletoPayApplication.java`, `config/ClockConfig.java`
- Create: `src/main/resources/application.yml`, `logback-spring.xml`, `src/test/resources/application-test.yml`
- Create: `compose.yaml` (postgres + kafka only; app added in Task 12)
- Test: `src/test/java/com/boletopay/support/{IntegrationTest,MutableClock,TestClockConfig}.java`, `src/test/java/com/boletopay/ApplicationContextIT.java`

**Interfaces:**
- Produces: `Clock` bean; abstract `IntegrationTest` (`@ActiveProfiles("test")`, Spring Boot on a fixed random port, shared Postgres + Kafka containers, `MutableClock clock` field autowired); `MutableClock.advance(Duration)`, `MutableClock.set(Instant)`; static `IntegrationTest.PORT`.

`application-test.yml` (grows as later tasks add properties; add these now so no task needs `@TestPropertySource`):

```yaml
outbox: { poll-interval: 50ms, send-timeout: 1s }
settlement: { timeout: 300ms, retry: { initial-backoff: 20ms } }
mock-settlement: { hang: 800ms }
reconciliation: { enabled: false }   # ITs call runOnce() themselves
spring.kafka.producer.properties: { max.block.ms: 1000, request.timeout.ms: 500, delivery.timeout.ms: 1000 }
```

- [ ] **Step 1: Initialise git and commit the existing docs**

```bash
cd /home/matheus.morillo/dev/processo-itau
git init -b main
printf 'target/\n.idea/\n*.iml\n.mmdcheck/\nnpmcache/\nnode_modules/\n' > .gitignore
git add .gitignore docs && git commit -m "docs: add boleto payment saga design and plan"
```

- [ ] **Step 2: Install the Maven wrapper without Maven**

```bash
curl -fsSLo /tmp/mw.zip https://repo.maven.apache.org/maven2/org/apache/maven/wrapper/maven-wrapper-distribution/3.3.2/maven-wrapper-distribution-3.3.2-only-script.zip
mkdir -p /tmp/mw && unzip -o /tmp/mw.zip -d /tmp/mw && cp /tmp/mw/mvnw /tmp/mw/mvnw.cmd . && chmod +x mvnw
mkdir -p .mvn/wrapper
echo 'distributionUrl=https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.9.9/apache-maven-3.9.9-bin.zip' > .mvn/wrapper/maven-wrapper.properties
```

Find the newest Boot 3.3.x:
`curl -s https://repo.maven.apache.org/maven2/org/springframework/boot/spring-boot-starter-parent/maven-metadata.xml | grep -o '3\.3\.[0-9]*' | sort -V | tail -1`

- [ ] **Step 3: Write `pom.xml`**

Parent `spring-boot-starter-parent` at the version from Step 2. Properties: `java.version=21`, `testcontainers.version=1.21.4` (or newer 1.21.x), `resilience4j.version=2.2.0`. Dependencies: `spring-boot-starter-web`, `-jdbc`, `-validation`, `-actuator`, `spring-kafka`, `flyway-core`, `flyway-database-postgresql`, `postgresql` (runtime), `springdoc-openapi-starter-webmvc-ui:2.5.0`, `io.github.resilience4j:resilience4j-retry` and `-circuitbreaker`, `net.logstash.logback:logstash-logback-encoder:7.4`. Test: `spring-boot-starter-test`, `org.testcontainers:junit-jupiter`, `:postgresql`, `:kafka`, `org.awaitility:awaitility`. Plugins: `spring-boot-maven-plugin`, `maven-failsafe-plugin` with `integration-test` + `verify` goals.

- [ ] **Step 4: Write `compose.yaml` with postgres and kafka, healthchecked**

```yaml
services:
  postgres:
    image: postgres:16-alpine
    environment: { POSTGRES_DB: boletopay, POSTGRES_USER: boletopay, POSTGRES_PASSWORD: boletopay }
    ports: ["5432:5432"]
    healthcheck: { test: ["CMD-SHELL", "pg_isready -U boletopay"], interval: 3s, retries: 20 }
  kafka:
    image: apache/kafka:3.7.1
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1"]
      interval: 5s
      retries: 30
```

- [ ] **Step 5: Write `application.yml` and `logback-spring.xml`**

`application.yml`: datasource `jdbc:postgresql://${DB_HOST:localhost}:5432/boletopay`, `spring.kafka.bootstrap-servers: ${KAFKA_BOOTSTRAP:localhost:9092}`, producer `acks: all`, `properties.enable.idempotence: true`, string serializers/deserializers, consumer `group-id: boletopay`, `auto-offset-reset: earliest`, `enable-auto-commit: false`. `management.endpoints.web.exposure.include: health`. `logback-spring.xml`: one console appender with `LogstashEncoder`, MDC included.

- [ ] **Step 6: Write `ClockConfig` (`@Bean Clock clock()` returns `Clock.systemUTC()`) and the test support**

`MutableClock extends Clock` holding an `AtomicReference<Instant>`, zone UTC. `TestClockConfig` is a `@TestConfiguration` exposing `@Bean @Primary MutableClock`, starting at `Instant.parse("2026-01-15T12:00:00Z")`. `IntegrationTest`: `@SpringBootTest(webEnvironment = DEFINED_PORT)`, `@Import(TestClockConfig.class)`, containers started once in a static block (singleton pattern, not `@Container`), `static final int PORT` from a free `ServerSocket(0)`, `@DynamicPropertySource` registering `spring.datasource.*`, `spring.kafka.bootstrap-servers`, `server.port`, `settlement.base-url=http://localhost:{PORT}/mock-settlement`. Expose `protected KafkaContainer kafka()` for Task 6's outage test.

- [ ] **Step 7: Write the failing context test**

```java
class ApplicationContextIT extends IntegrationTest {
    @Autowired JdbcTemplate jdbc;
    @Autowired KafkaAdmin admin;

    @Test void connectsToPostgresAndKafka() {
        assertThat(jdbc.queryForObject("select 1", Integer.class)).isEqualTo(1);
        assertThat(admin.clusterId()).isNotBlank();
    }
}
```

- [ ] **Step 8: Run `./mvnw verify`**

Expected: `ApplicationContextIT` passes, `BUILD SUCCESS`. If Testcontainers fails with `client version ... is too old`, the Testcontainers version is below 1.21.4. Raise it, don't work around it.

- [ ] **Step 9: Verify Compose infra comes up healthy**

Run: `docker compose up -d && docker compose ps` — both services `healthy` within 60s. Then `docker compose down -v`.

- [ ] **Step 10: Commit**

```bash
git add -A && git commit -m "build: spring boot skeleton, compose infra, testcontainers base"
```

---

### Task 2: Check-digit arithmetic, verified against real boletos

**Files:**
- Create: `src/main/java/com/boletopay/boleto/CheckDigits.java`
- Test: `src/test/java/com/boletopay/support/RealBoletoSamples.java`, `src/test/java/com/boletopay/boleto/CheckDigitsTest.java`

**Interfaces:**
- Produces:
  - `static int CheckDigits.mod10(String digits)` (FEBRABAN modulo 10, used by bank título fields and arrecadação with pos 3 ∈ {6,7})
  - `static int CheckDigits.mod11BankTitulo(String digits)` (general DV of bank título)
  - `static int CheckDigits.mod11Arrecadacao(String digits)` (arrecadação with pos 3 ∈ {8,9})
  - `RealBoletoSamples` constants: `BANK_TITULO_LINHAS` (≥2, from ≥2 different banks), `ARRECADACAO_MOD10_LINHAS` (≥1, pos 3 = 6), `ARRECADACAO_MOD11_LINHAS` (≥1, pos 3 = 8), each with a `// source:` comment, plus the expected amount and due date the source states.

- [ ] **Step 1: Collect real samples and verify the three open points (spec §6 verification callout)**

Use WebSearch/WebFetch on FEBRABAN layout documentation ("Layout Padrão de Arrecadação/Recebimento com Utilização do Código de Barras", and the bank título "boleto de pagamento" specification) and bank-published examples. Record each sample with its source URL in `RealBoletoSamples`. In the same sources, confirm:
1. Bank título modulo 11: weights 2→9 cycling from the right, `dv = 11 - (sum % 11)`, and results 0, 10, 11 become 1.
2. Arrecadação modulo 11: same weights, remainder 0 or 1 gives DV 0, otherwise `11 - remainder`.
3. Due-date factor rollover: factor 1000 is 2025-02-22 (new base 2022-05-29), the old base 1997-10-07 reached 9999 on 2025-02-21.

If the sources disagree with any of these, the sources win. Record the difference in the commit message. If no real sample can be found for a family, stop and ask the user for one. Do not continue with self-generated samples.

Candidate to confirm against a source (a widely cited Banco do Brasil example): `00190.50095 40144.816069 06809.350314 3 37370000000100`.

- [ ] **Step 2: Write the failing tests**

```java
class CheckDigitsTest {
    @Test void mod10_matchesFieldDvsOfRealBankTitulos() {
        for (String linha : RealBoletoSamples.BANK_TITULO_LINHAS) {
            String d = linha.replaceAll("\\D", "");
            assertThat(CheckDigits.mod10(d.substring(0, 9))).isEqualTo(d.charAt(9) - '0');
            assertThat(CheckDigits.mod10(d.substring(10, 20))).isEqualTo(d.charAt(20) - '0');
            assertThat(CheckDigits.mod10(d.substring(21, 31))).isEqualTo(d.charAt(31) - '0');
        }
    }
    @Test void mod11BankTitulo_matchesGeneralDvOfRealBankTitulos() { /* rebuild the 44-digit barcode (Task 3 layout), drop pos 5, compare */ }
    @Test void mod10_matchesBlockDvsOfRealArrecadacaoPos3Equals6() { /* 4 blocks of 11 + DV */ }
    @Test void mod11Arrecadacao_matchesBlockDvsOfRealArrecadacaoPos3Equals8() { }
    @Test void mod11BankTitulo_mapsRemainders0And1To1() {
        // find inputs by brute force over short strings whose raw result is 0, 10 or 11, assert 1
    }
    @Test void mod11Arrecadacao_mapsRemainders0And1To0() { }
}
```

- [ ] **Step 3: Run and see them fail** — `./mvnw test -Dtest=CheckDigitsTest`. Expected: compilation failure, `CheckDigits` missing.

- [ ] **Step 4: Implement `CheckDigits`** per the rules confirmed in Step 1. Modulo 10: weights 2,1 alternating from the right, two-digit products contribute the sum of their digits, `dv = (10 - sum % 10) % 10`.

- [ ] **Step 5: Run and see them pass** — `./mvnw test -Dtest=CheckDigitsTest`. Expected: PASS.

- [ ] **Step 6: Commit** — `git add -A && git commit -m "feat(boleto): FEBRABAN check digits verified against real samples"`

---

### Task 3: Boleto parser for both families

**Files:**
- Create: `boleto/{BoletoType,BoletoReason,InvalidBoletoException,DueDates,ParsedBoleto,BoletoParser}.java`
- Test: `boleto/BoletoParserTest.java`, `boleto/DueDatesTest.java`, `support/BoletoTestFactory.java`, `support/DemoBoletos.java`, `boleto/DemoBoletosTest.java`

**Interfaces:**
- Consumes: `CheckDigits`
- Produces:
  - `enum BoletoType { BANK_TITULO, ARRECADACAO }`
  - `enum BoletoReason { INVALID_LENGTH, NON_NUMERIC, INVALID_DV_FIELD_1, INVALID_DV_FIELD_2, INVALID_DV_FIELD_3, INVALID_DV_BLOCK_1, INVALID_DV_BLOCK_2, INVALID_DV_BLOCK_3, INVALID_DV_BLOCK_4, INVALID_DV_GENERAL, UNSUPPORTED_CURRENCY, INVALID_VALUE_IDENTIFIER }`
  - `InvalidBoletoException(BoletoReason reason)` with `reason()`, unchecked
  - `record ParsedBoleto(BoletoType type, String barcode, Long amountCents, boolean amountIsMonetary, LocalDate dueDate, String bankCode, String segment)`. `barcode` is always the 44-digit form. `amountCents` is null when not monetary. `dueDate` is null for arrecadação and factor 0. `bankCode` is null for arrecadação, `segment` null for bank título.
  - `BoletoParser(Clock clock)` Spring `@Component`, `ParsedBoleto parse(String raw)`
  - `static Optional<LocalDate> DueDates.fromFactor(int factor, LocalDate today)`
  - `BoletoTestFactory.bankTituloLinha(String bank3, int factor, long cents)` and `arrecadacaoLinha(char segment, char valueId, long cents)`. Test-only, used for demo codes and reason-code mutations, never as DV proof.
  - `DemoBoletos` constants: `HAPPY_150_00`, `REJECT_150_66`, `PARK_150_77`, `RESEND_150_88`, `RETRY_150_99` (bank título linhas), `ARRECADACAO_89_90` (pos 3 = 6).

Layout rules (bank título, 0-indexed over the 47-digit linha `L`): barcode = `L[0..4) + L[32] + L[33..47) + L[4..9) + L[10..20) + L[21..31)`. Field DVs at `L[9]`, `L[20]`, `L[31]` cover `L[0..9)`, `L[10..20)`, `L[21..31)`. Barcode positions (1-indexed): bank 1–3, currency 4 (`9` only, else `UNSUPPORTED_CURRENCY`), general DV 5 over the other 43 digits, factor 6–9, amount 10–19. Arrecadação: 48-digit linha is four groups of 11 digits + DV; barcode = concatenation of the four 11-digit groups. Position 1 = `8`, position 3 ∈ {6,7,8,9} selects mod10 (6,7) or mod11 (8,9), anything else `INVALID_VALUE_IDENTIFIER`. General DV is position 4 over the other 43 digits. Value is positions 5–15, monetary only for 6 and 8.

Validation order (decides which reason wins): strip `[\s.\-]` → non-digits `NON_NUMERIC` → length not in {44,47,48} `INVALID_LENGTH` → family by first digit (48 must start with 8, 47 must not, else `INVALID_LENGTH`) → field/block DVs left to right → general DV.

Due date: candidates `1997-10-07 + factor` and `2022-05-29 + factor`, pick the one closest to `today`. Factor 0 means no due date.

- [ ] **Step 1: Write the failing tests**

```java
class DueDatesTest {
    @Test void factor1000AfterRolloverIs2025_02_22() { assertThat(DueDates.fromFactor(1000, LocalDate.of(2025,3,1))).contains(LocalDate.of(2025,2,22)); }
    @Test void factor9999BeforeRolloverIs2025_02_21() { assertThat(DueDates.fromFactor(9999, LocalDate.of(2025,2,1))).contains(LocalDate.of(2025,2,21)); }
    @Test void factor1000In2001IsJuly2000() { assertThat(DueDates.fromFactor(1000, LocalDate.of(2001,1,1))).contains(LocalDate.of(2000,7,3)); }
    @Test void factor0HasNoDueDate() { assertThat(DueDates.fromFactor(0, LocalDate.of(2026,1,1))).isEmpty(); }
}

class BoletoParserTest {
    BoletoParser parser = new BoletoParser(Clock.fixed(Instant.parse("2026-01-15T12:00:00Z"), ZoneOffset.UTC));
    // One test per RealBoletoSamples entry: type, amountCents, dueDate, bankCode as stated by the source.
    @Test void realBankTitulosParseToSourceValues() { }
    @Test void realArrecadacaoMod10AndMod11Parse() { }
    @Test void linhaAndBarcodeFormsGiveTheSameResult() { /* parse(linha).barcode() then parse(barcode) equals */ }
    @Test void formattingIsStripped() { /* dots, spaces, hyphens */ }
    @Test void rejectsNonNumeric() { assertReason("abc", NON_NUMERIC); }
    @Test void rejectsWrongLength() { assertReason("1".repeat(46), INVALID_LENGTH); }
    @Test void rejectsEachFieldDvOffByOne() { /* +1 mod 10 on L[9], L[20], L[31] → FIELD_1..3 */ }
    @Test void rejectsGeneralDvOffByOne() { }
    @Test void rejectsEachArrecadacaoBlockDvOffByOne() { }
    @Test void rejectsValueIdentifierOutside6To9() { assertReason(arrecadacaoWithPos3('5'), INVALID_VALUE_IDENTIFIER); }
    @Test void referenceQuantityIsNotMonetary() {   // Review Focus 1
        var p = parser.parse(BoletoTestFactory.arrecadacaoLinha('2', '7', 12345));
        assertThat(p.amountIsMonetary()).isFalse();
        assertThat(p.amountCents()).isNull();
    }
    @Test void factorZeroHasNoDueDateAndZeroAmountParses() {   // Review Focus 2
        var p = parser.parse(BoletoTestFactory.bankTituloLinha("341", 0, 0));
        assertThat(p.dueDate()).isNull();
        assertThat(p.amountCents()).isZero();
    }
}

class DemoBoletosTest {
    @Test void demoCodesParseToTheirMagicAmounts() {
        assertThat(parser.parse(DemoBoletos.PARK_150_77).amountCents()).isEqualTo(15077L);
        // ... one line per constant
    }
}
```

- [ ] **Step 2: Run and see them fail** — `./mvnw test -Dtest='BoletoParserTest,DueDatesTest,DemoBoletosTest'`. Expected: compilation failure.

- [ ] **Step 3: Implement `DueDates`, `BoletoParser` and `BoletoTestFactory`.**

- [ ] **Step 4: Generate the demo codes**

Write a throwaway JUnit test that prints `BoletoTestFactory` output for bank `341`, factor = days from 2022-05-29 to 2026-12-31, amounts 15000, 15066, 15077, 15088, 15099, plus arrecadação segment `8`, value id `6`, 8990 cents. Paste the literals into `DemoBoletos` and delete the throwaway test.

- [ ] **Step 5: Run and see them pass** — same command. Expected: PASS.

- [ ] **Step 6: Commit** — `git commit -am "feat(boleto): parse and validate bank título and arrecadação"` (add new files first).

---

### Task 4: Inquiry endpoint, masking, problem details

**Files:**
- Create: `common/Masking.java`, `api/{ApiError,ApiException,ApiExceptionHandler}.java`, `boleto/{BoletoController,InquiryResponse,BeneficiarioRegistry,MockBeneficiarioRegistry}.java`
- Test: `common/MaskingTest.java`, `boleto/BoletoControllerTest.java`

**Interfaces:**
- Consumes: `BoletoParser`, `ParsedBoleto`, `InvalidBoletoException`
- Produces:
  - `static String Masking.barcode(String code)` returns `"****" + last 4 digits`, or `"****"` for null or shorter than 4
  - `enum ApiError { MISSING_IDEMPOTENCY_KEY, IDEMPOTENCY_KEY_REUSED, UNKNOWN_ACCOUNT, ZERO_AMOUNT, AMOUNT_NOT_MONETARY, WORKFLOW_NOT_FOUND, INVALID_WORKFLOW_ID }`
  - `ApiException(HttpStatus status, ApiError error)`
  - `ApiExceptionHandler` maps `InvalidBoletoException` to 422 and `ApiException` to its status, both as RFC 7807 `ProblemDetail` with property `reason` = enum name. A missing header or parameter maps to 400.
  - `interface BeneficiarioRegistry { Beneficiario resolve(ParsedBoleto b); record Beneficiario(String name, String document) {} }`
  - `MockBeneficiarioRegistry`: deterministic from `bankCode` (or `segment` for arrecadação), e.g. name `"Beneficiário Demo " + code`, document a fixed fake CNPJ per code
  - `GET /api/v1/boletos?code=` returns `InquiryResponse` with the exact shape of spec §11. `normalizedBarcode` is masked. Amount `value` is a decimal string with 2 places. `source` ∈ {`COMPUTED`, `MOCKED`, `NOT_AVAILABLE`}. The beneficiário document is masked with `Masking.barcode` too.

- [ ] **Step 1: Write the failing tests**

```java
class MaskingTest {
    @Test void keepsLastFour() { assertThat(Masking.barcode("34191790010104351004791020150008291070026000")).isEqualTo("****6000"); }
    @Test void shortOrNullIsFullyMasked() { assertThat(Masking.barcode("12")).isEqualTo("****"); assertThat(Masking.barcode(null)).isEqualTo("****"); }
}

@WebMvcTest(BoletoController.class)
@Import({BoletoParser.class, MockBeneficiarioRegistry.class, ApiExceptionHandler.class, ClockConfig.class})
class BoletoControllerTest {
    @Autowired MockMvc mvc;
    @Test void bankTituloShowsComputedAndMockedProvenance() throws Exception {
        mvc.perform(get("/api/v1/boletos").param("code", RealBoletoSamples.BANK_TITULO_LINHAS.get(0)))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.type").value("BANK_TITULO"))
           .andExpect(jsonPath("$.normalizedBarcode").value(startsWith("****")))
           .andExpect(jsonPath("$.amount.source").value("COMPUTED"))
           .andExpect(jsonPath("$.dueDate.source").value("COMPUTED"))
           .andExpect(jsonPath("$.beneficiario.source").value("MOCKED"));
    }
    @Test void arrecadacaoDueDateIsNotAvailableWithReason() { /* $.dueDate.value null, source NOT_AVAILABLE, reason present */ }
    @Test void referenceQuantityAmountIsNotAvailable() { /* $.amount.source NOT_AVAILABLE, reason present */ }
    @Test void invalidDvReturns422WithReason() { /* status 422, $.reason INVALID_DV_GENERAL */ }
    @Test void missingCodeReturns400() { }
}
```

- [ ] **Step 2: Run and see them fail** — `./mvnw test -Dtest='MaskingTest,BoletoControllerTest'`.
- [ ] **Step 3: Implement.** Annotate the controller with springdoc `@Operation`/`@Parameter` descriptions.
- [ ] **Step 4: Run and see them pass.**
- [ ] **Step 5: Commit** — `git add -A && git commit -m "feat(api): boleto inquiry with provenance and problem details"`

---

### Task 5: Transition table

**Files:**
- Create: `saga/{SagaState,Trigger,Effect,Transition,TransitionTable}.java`
- Test: `saga/TransitionTableTest.java`

**Interfaces:**
- Produces:
  - `enum SagaState { RECEIVED, VALIDATED, RESERVED_BALANCE, SETTLEMENT_SENT, DONE, REJECTED, SETTLEMENT_UNKNOWN; boolean terminal() }` (terminal = DONE, REJECTED)
  - `enum Trigger { BARCODE_VALIDATED, BARCODE_INVALID, BALANCE_RESERVED, INSUFFICIENT_FUNDS, SETTLEMENT_CONFIRMED, SETTLEMENT_REJECTED, SETTLEMENT_OUTCOME_UNKNOWN, SETTLEMENT_NOT_SEEN, SETTLEMENT_CANCELLED }`
  - `enum Effect { VALIDATE_BARCODE, RESERVE_BALANCE, SETTLE_PAYMENT, CAPTURE_RESERVATION, RELEASE_RESERVATION }`
  - `record Transition(List<SagaState> path, Effect effect, String reason)`. `path` is every state entered in order (last = new state). `effect` and `reason` are nullable.
  - `static Optional<Transition> TransitionTable.next(SagaState from, Trigger trigger)`. Empty means illegal.

The complete legal table (§7). Everything else is illegal:

| From | Trigger | Path | Effect | Reason |
|---|---|---|---|---|
| RECEIVED | BARCODE_VALIDATED | VALIDATED | RESERVE_BALANCE | |
| RECEIVED | BARCODE_INVALID | REJECTED | | INVALID_BARCODE |
| VALIDATED | BALANCE_RESERVED | RESERVED_BALANCE, SETTLEMENT_SENT | SETTLE_PAYMENT | |
| VALIDATED | INSUFFICIENT_FUNDS | REJECTED | | INSUFFICIENT_FUNDS |
| SETTLEMENT_SENT, SETTLEMENT_UNKNOWN | SETTLEMENT_CONFIRMED | DONE | CAPTURE_RESERVATION | |
| SETTLEMENT_SENT, SETTLEMENT_UNKNOWN | SETTLEMENT_REJECTED | REJECTED | RELEASE_RESERVATION | SETTLEMENT_REJECTED |
| SETTLEMENT_SENT, SETTLEMENT_UNKNOWN | SETTLEMENT_NOT_SEEN | SETTLEMENT_SENT | SETTLE_PAYMENT | |
| SETTLEMENT_SENT, SETTLEMENT_UNKNOWN | SETTLEMENT_CANCELLED | REJECTED | RELEASE_RESERVATION | SETTLEMENT_ABANDONED |
| SETTLEMENT_SENT | SETTLEMENT_OUTCOME_UNKNOWN | SETTLEMENT_UNKNOWN | | |

- [ ] **Step 1: Write the failing tests**

```java
class TransitionTableTest {
    static Stream<Arguments> legal() { /* one row per line of the table above, both "from" states expanded */ }

    @ParameterizedTest @MethodSource("legal")
    void legalTransition(SagaState from, Trigger t, List<SagaState> path, Effect effect, String reason) {
        assertThat(TransitionTable.next(from, t)).contains(new Transition(path, effect, reason));
    }

    @Test void everyOtherPairIsIllegal() {
        Set<String> legalKeys = legal().map(a -> a.get()[0] + "/" + a.get()[1]).collect(toSet());
        for (SagaState s : SagaState.values()) for (Trigger t : Trigger.values())
            if (!legalKeys.contains(s + "/" + t)) assertThat(TransitionTable.next(s, t)).as(s + "/" + t).isEmpty();
    }

    @Test void terminalStatesAbsorbEverything() {
        for (Trigger t : Trigger.values()) {
            assertThat(TransitionTable.next(SagaState.DONE, t)).isEmpty();
            assertThat(TransitionTable.next(SagaState.REJECTED, t)).isEmpty();
        }
    }

    @Test void timeoutNeverCompensates() {
        assertThat(TransitionTable.next(SagaState.SETTLEMENT_SENT, Trigger.SETTLEMENT_OUTCOME_UNKNOWN).orElseThrow().effect()).isNull();
    }
}
```

- [ ] **Step 2: Run and see them fail** — `./mvnw test -Dtest=TransitionTableTest`.
- [ ] **Step 3: Implement** the table as an `EnumMap<SagaState, EnumMap<Trigger, Transition>>` built in a static initialiser.
- [ ] **Step 4: Run and see them pass.**
- [ ] **Step 5: Commit** — `git add -A && git commit -m "feat(saga): transition table with illegal-transition guard"`

---

### Task 6: Messages, outbox writer and polling dispatcher

**Files:**
- Create: `messaging/{SagaMessage,Topics,MessageCodec}.java`, `outbox/{OutboxWriter,OutboxDispatcher,OutboxProperties}.java`, `config/KafkaConfig.java` (topics + producer only here), `db/migration/V1__outbox.sql`
- Test: `messaging/MessageCodecTest.java`, `outbox/OutboxDispatcherIT.java`

**Interfaces:**
- Produces:
  - `sealed interface SagaMessage { UUID sagaId(); }` with Jackson `@JsonTypeInfo(use = NAME, property = "type")` and these nested records:
    - commands: `ValidateBarcode(UUID sagaId, String barcode)`, `ReserveBalance(UUID sagaId, String accountId, long amountCents)`, `SettlePayment(UUID sagaId, String settlementKey, long amountCents)`, `CaptureReservation(UUID sagaId)`, `ReleaseReservation(UUID sagaId)`
    - events: `BarcodeValidated(UUID sagaId)`, `BarcodeInvalid(UUID sagaId, String reason)`, `BalanceReserved(UUID sagaId)`, `InsufficientFunds(UUID sagaId)`, `SettlementConfirmed(UUID sagaId)`, `SettlementRejected(UUID sagaId)`, `SettlementOutcomeUnknown(UUID sagaId)`, `ReservationCaptured(UUID sagaId)`, `ReservationReleased(UUID sagaId)`
  - `Topics` constants `PAYMENT_COMMANDS`, `SETTLEMENT_COMMANDS`, `PAYMENT_EVENTS`, `DLQ`, and `static String Topics.of(SagaMessage m)` (`SettlePayment` → settlement.commands, other commands → payment.commands, events → payment.events)
  - `MessageCodec` `@Component`: `String encode(SagaMessage m)`, `SagaMessage decode(String json)`
  - `OutboxWriter.append(SagaMessage m)` with `@Transactional(propagation = MANDATORY)`, inserting `status='PENDING'`, `next_attempt_at = clock.instant()`
  - `boolean OutboxWriter.hasUnsent(UUID sagaId, String messageType)` (status `PENDING` or `FAILED`)
  - `int OutboxDispatcher.dispatchOnce()` returns rows published. A `@Scheduled(fixedDelayString = "${outbox.poll-interval:200ms}")` wrapper calls it unless paused. `void pause()` / `void resume()` flip an `AtomicBoolean` (test toggle, also handy for demos). `@EnableScheduling` on the application.
  - Kafka record headers: `event-id` (outbox id), `message-type` (simple class name)

`V1__outbox.sql`:

```sql
CREATE TABLE outbox (
  id              bigserial PRIMARY KEY,
  saga_id         uuid        NOT NULL,
  topic           text        NOT NULL,
  message_type    text        NOT NULL,
  payload         jsonb       NOT NULL,
  status          text        NOT NULL CHECK (status IN ('PENDING','PUBLISHED','FAILED')),
  attempts        int         NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL,
  created_at      timestamptz NOT NULL,
  published_at    timestamptz
);
CREATE INDEX outbox_unsent ON outbox (saga_id, id) WHERE status <> 'PUBLISHED';
```

The dispatcher's cycle is exactly §9 "Dispatcher read cycle": `pg_try_advisory_xact_lock(4242)`, the `DISTINCT ON (saga_id)` head query with `:now` instead of `now()`, `LIMIT 100`, send all, wait with `outbox.send-timeout` (default 5s), update each row, commit. Failure backoff `min(1s × 2^attempts, 60s)`, `FAILED` at `outbox.max-attempts` (default 10). Producer config: `acks=all`, idempotence on. Topics are `NewTopic` beans, 3 partitions, replication 1.

- [ ] **Step 1: Write the failing tests**

```java
class MessageCodecTest {
    @ParameterizedTest @MethodSource("allMessages")   // one instance of every record
    void roundTrips(SagaMessage m) { assertThat(codec.decode(codec.encode(m))).isEqualTo(m); }
    @Test void topicRouting() {
        assertThat(Topics.of(new SettlePayment(id, "stl-x", 1))).isEqualTo("settlement.commands");
        assertThat(Topics.of(new ReserveBalance(id, "ACC-001", 1))).isEqualTo("payment.commands");
        assertThat(Topics.of(new BalanceReserved(id))).isEqualTo("payment.events");
    }
}

class OutboxDispatcherIT extends IntegrationTest {   // @BeforeEach dispatcher.pause(), @AfterEach resume(); drive with dispatchOnce()
    @Test void appendOutsideTransactionFails() { assertThatThrownBy(() -> writer.append(new BalanceReserved(id))).isInstanceOf(IllegalTransactionStateException.class); }
    @Test void rolledBackTransactionPublishesNothing() { /* append inside tx that throws, dispatchOnce() == 0 */ }
    @Test void publishesCommittedRowKeyedBySagaWithEventIdHeader() { /* consume payment.events, key == sagaId, header event-id == row id, row PUBLISHED */ }
    @Test void rowsOfOneSagaArePublishedInOrder() { /* 3 rows same saga, dispatch until drained, consumed order == insert order */ }
    @Test void brokerOutageThenRecoveryLosesNothing() {
        // pause the Kafka container (DockerClientFactory.instance().client().pauseContainerCmd(kafka().getContainerId()))
        // append 2 rows, dispatchOnce() == 0, rows PENDING with attempts == 1 and next_attempt_at in the future
        // unpause, clock.advance(2s), dispatch until drained, both consumed
    }
    @Test void failedHeadRowBlocksOnlyItsOwnSaga() { /* saga A head row FAILED, saga B published, A's later row stays PENDING */ }
    @Test void rowBecomesFailedAfterMaxAttempts() { }
}
```

- [ ] **Step 2: Run and see them fail** — `./mvnw verify -Dit.test=OutboxDispatcherIT -Dtest=MessageCodecTest`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run and see them pass.**
- [ ] **Step 5: Commit** — `git add -A && git commit -m "feat(outbox): transactional outbox with ordered polling dispatcher"`

---

### Task 7: Saga start, idempotency, payment and status endpoints

**Files:**
- Create: `db/migration/V2__saga_and_ledger.sql`, `saga/{Saga,SagaRepository,IdempotencyRepository,SagaOrchestrator,SagaProperties}.java`, `ledger/{AccountRepository,ReservationRepository}.java` (read methods only here), `payment/{PaymentController,PaymentRequest,PaymentAccepted,PaymentStatusResponse}.java`
- Test: `payment/PaymentApiIT.java`, `payment/OpenApiIT.java`

**Interfaces:**
- Consumes: `BoletoParser`, `OutboxWriter`, `SagaMessage.ValidateBarcode`, `ApiException`/`ApiError`, `SagaState`
- Produces:
  - `record Saga(UUID id, SagaState state, String reason, String lastTrigger, String barcode, long amountCents, String payerAccountId, String settlementKey, int attempts, int resendCount, Instant nextAttemptAt, Instant deadlineAt, Instant createdAt, Instant updatedAt)`
  - `SagaRepository`: `void insert(Saga s)`, `Optional<Saga> findById(UUID id)`, `Optional<Saga> lockById(UUID id)` (`FOR UPDATE`), `void update(Saga s)`, `void recordTransition(UUID sagaId, SagaState from, SagaState to, String trigger, Instant at)`, `List<TransitionRecord> history(UUID sagaId)` with `record TransitionRecord(SagaState from, SagaState to, String trigger, Instant at)`
  - `IdempotencyRepository`: `boolean insertIfAbsent(String key, String requestHash, UUID sagaId)` (`INSERT … ON CONFLICT (key) DO NOTHING`, true when inserted), `Optional<IdempotencyRecord> find(String key)` with `record IdempotencyRecord(String key, String requestHash, UUID sagaId)`
  - `SagaOrchestrator.start(String idempotencyKey, PaymentRequest request, ParsedBoleto boleto) → StartResult`, `@Transactional`, with `record StartResult(UUID workflowId, boolean created)`. Hash = SHA-256 hex of `barcode + "|" + payerAccountId`. Same key, different hash → `ApiException(409, IDEMPOTENCY_KEY_REUSED)`. Inserts saga `RECEIVED` with `deadlineAt = now + saga.settlement-window` (default 30m), records transition `null → RECEIVED` trigger `START`, appends `ValidateBarcode`.
  - Test support: `IntegrationTest.newAccount(long cents) → String` inserts `ACC-` + random UUID and returns the id; `IntegrationTest.balanceOf(String accountId) → long`.
  - `AccountRepository.exists(String accountId)`, `ReservationRepository.findBySagaId(UUID) → Optional<Reservation>` with `record Reservation(UUID id, UUID sagaId, String accountId, long amountCents, String status)`
  - `POST /api/v1/payments` with header `Idempotency-Key`, body `PaymentRequest(String code, String payerAccountId)` (both `@NotBlank`) → `202 PaymentAccepted(UUID workflowId, String status)` when created, `200` on replay
  - `GET /api/v1/payments/status?workflowId=` → `PaymentStatusResponse(UUID workflowId, String status, String step, String reason, String reservation, int attempts, int resendCount, Instant deadline, List<TransitionRecord> history)`. `step` = `lastTrigger`, `reservation` = reservation status or null.

Order of checks in the controller: header present and non-blank (400 `MISSING_IDEMPOTENCY_KEY`) → parse (422 boleto reason) → `amountIsMonetary` (422 `AMOUNT_NOT_MONETARY`) → `amountCents > 0` (422 `ZERO_AMOUNT`) → account exists (422 `UNKNOWN_ACCOUNT`) → `start`.

`V2__saga_and_ledger.sql`:

```sql
CREATE TABLE saga (
  id uuid PRIMARY KEY, state text NOT NULL, reason text, last_trigger text,
  barcode text NOT NULL, amount_cents bigint NOT NULL, payer_account_id text NOT NULL,
  settlement_key text UNIQUE, attempts int NOT NULL DEFAULT 0, resend_count int NOT NULL DEFAULT 0,
  next_attempt_at timestamptz, deadline_at timestamptz NOT NULL,
  created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL
);
CREATE INDEX saga_reconcilable ON saga (next_attempt_at) WHERE state IN ('SETTLEMENT_UNKNOWN','SETTLEMENT_SENT');
CREATE TABLE saga_transition (
  id bigserial PRIMARY KEY, saga_id uuid NOT NULL REFERENCES saga(id),
  from_state text, to_state text NOT NULL, trigger text NOT NULL, at timestamptz NOT NULL
);
CREATE TABLE idempotency_key (
  key text PRIMARY KEY, request_hash text NOT NULL, saga_id uuid NOT NULL, created_at timestamptz NOT NULL
);
CREATE TABLE account (id text PRIMARY KEY, balance_cents bigint NOT NULL CHECK (balance_cents >= 0));
CREATE TABLE reservation (
  id uuid PRIMARY KEY, saga_id uuid NOT NULL UNIQUE, account_id text NOT NULL REFERENCES account(id),
  amount_cents bigint NOT NULL, status text NOT NULL CHECK (status IN ('HELD','CAPTURED','RELEASED')),
  created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL
);
INSERT INTO account VALUES ('ACC-001', 100000000), ('ACC-002', 10000);  -- R$ 1,000,000.00 and R$ 100.00
```

- [ ] **Step 1: Write the failing tests**

```java
class PaymentApiIT extends IntegrationTest {
    @Test void createsSagaAndReturns202() { /* 202, workflowId; saga row exists; outbox has ValidateBarcode for it */ }
    @Test void replaySameKeySameBodyReturns200SameWorkflow() { }
    @Test void replaySameKeyDifferentBodyReturns409() { /* reason IDEMPOTENCY_KEY_REUSED */ }
    @Test void concurrentIdenticalRequestsCreateExactlyOneSaga() {
        // 10 threads released by a CountDownLatch, same key + body
        // all responses carry the same workflowId; count(*) from saga where id = it == 1; exactly one 202
    }
    @Test void missingOrBlankIdempotencyKeyReturns400() { }        // Review Focus 3
    @Test void unknownAccountReturns422() { }                      // Review Focus 4
    @Test void zeroAmountReturns422() { }                          // Review Focus 2
    @Test void referenceQuantityReturns422AmountNotMonetary() { }  // Review Focus 1
    @Test void invalidBoletoReturns422WithReason() { }
    @Test void statusOfUnknownWorkflowIs404AndMalformedIs400() { } // Review Focus 5
    @Test void statusShowsHistoryAndDeadline() { /* history[0].to == RECEIVED, deadline == createdAt + 30m */ }
}

class OpenApiIT extends IntegrationTest {
    @Test void documentsTheThreeEndpoints() { /* GET /v3/api-docs contains /api/v1/boletos, /api/v1/payments, /api/v1/payments/status and not /mock-settlement */ }
}
```

- [ ] **Step 2: Run and see them fail** — `./mvnw verify -Dit.test='PaymentApiIT,OpenApiIT' -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run and see them pass.**
- [ ] **Step 5: Commit** — `git add -A && git commit -m "feat(payment): idempotent saga start, payment and status endpoints"`

---

### Task 8: Orchestrator transitions, validation and balance participants, DLQ

**Files:**
- Modify: `saga/SagaOrchestrator.java` (add `apply`, `handle`, `recordInconclusive`), `ledger/{AccountRepository,ReservationRepository}.java` (write methods), `config/KafkaConfig.java` (consumer error handler)
- Create: `saga/PaymentEventListener.java`, `participant/{PaymentCommandListener,ValidationParticipant,BalanceParticipant}.java`
- Test: `saga/SagaFlowToSettlementIT.java`, `participant/BalanceParticipantIT.java`

**Interfaces:**
- Consumes: `TransitionTable`, `SagaRepository`, `OutboxWriter`, `ReservationRepository`, `BoletoParser`
- Produces:
  - `SagaOrchestrator.apply(UUID sagaId, Trigger trigger)`, `@Transactional`. It locks the row, looks up `TransitionTable.next`, and on illegal logs at INFO (`sagaId`, state, trigger) and returns. Otherwise it records one `saga_transition` row per state in `path`, sets state, reason and `lastTrigger`, and runs the effect:
    - entering SETTLEMENT_SENT with a null key sets `settlementKey = "stl-" + sagaId`
    - effect `SETTLE_PAYMENT` appends `SettlePayment` unless `outboxWriter.hasUnsent(sagaId, "SettlePayment")`
    - trigger `SETTLEMENT_NOT_SEEN` increments `resendCount`
    - entering SETTLEMENT_UNKNOWN sets `nextAttemptAt = now`, `attempts = 0`
    - other effects append the matching command (`ReserveBalance` carries `payerAccountId`, `amountCents`)
  - `SagaOrchestrator.handle(SagaMessage event)` maps events to triggers. `ReservationCaptured`/`ReservationReleased` only record a history row with the same from/to state, no transition.
  - `SagaOrchestrator.recordInconclusive(UUID sagaId)`, `@Transactional`: `attempts + 1`, `nextAttemptAt = now + min(5s × 2^attempts, 5m)`, state unchanged
  - `BalanceParticipant.reserve(ReserveBalance)`, `capture(CaptureReservation)`, `release(ReleaseReservation)`, each `@Transactional` and idempotent:
    - reserve: an existing reservation for the saga re-emits `BalanceReserved`. Otherwise `UPDATE account SET balance_cents = balance_cents - :amt WHERE id = :acc AND balance_cents >= :amt`: 1 row inserts `HELD` + `BalanceReserved`, 0 rows emits `InsufficientFunds`.
    - capture: `UPDATE reservation SET status='CAPTURED' WHERE saga_id=? AND status='HELD'`, emits `ReservationCaptured` only when 1 row changed
    - release: `UPDATE reservation SET status='RELEASED' WHERE saga_id=? AND status='HELD'`, credits the account only when 1 row changed, emits `ReservationReleased` only then. Release of a missing reservation is a no-op.
  - `ValidationParticipant.validate(ValidateBarcode)` re-parses and emits `BarcodeValidated` or `BarcodeInvalid(reason)` via the outbox
  - Listeners: `PaymentEventListener` on `payment.events` (group `orchestrator`), `PaymentCommandListener` on `payment.commands` (group `participants`). Each listener method decodes with `MessageCodec`, sets MDC `sagaId`, and delegates. `KafkaConfig` adds a `DefaultErrorHandler(new DeadLetterPublishingRecoverer(template, (r, e) -> new TopicPartition(Topics.DLQ, -1)), new FixedBackOff(500, 2))` and `AckMode.RECORD`. The DLQ publisher is the only `KafkaTemplate` use outside the dispatcher. It handles undeliverable input, not business messages.

- [ ] **Step 1: Write the failing tests**

```java
class SagaFlowToSettlementIT extends IntegrationTest {
    @Test void validPaymentReachesSettlementSentWithKeyAndCommand() {
        // POST DemoBoletos.HAPPY_150_00 for newAccount(1_000_000)
        // await: state SETTLEMENT_SENT; history to-states contain VALIDATED, RESERVED_BALANCE, SETTLEMENT_SENT in order
        // settlement_key == "stl-" + id; reservation HELD; that account's balance down by 15000
        // outbox has a SettlePayment row for the saga
    }
    @Test void insufficientFundsRejectsWithoutReservation() { /* newAccount(100), REJECTED, reason INSUFFICIENT_FUNDS, no reservation row */ }
    @Test void lateEventOnTerminalSagaIsNoOp() { /* drive to REJECTED, orchestrator.apply(id, SETTLEMENT_CONFIRMED), state still REJECTED, no new history rows */ }
    @Test void undecodableMessageGoesToDlq() { /* raw "not json" to payment.events, consumed from payment.dlq */ }
}

class BalanceParticipantIT extends IntegrationTest {
    @Test void duplicateReserveHoldsFundsOnce() { }
    @Test void captureTwiceIsNoOp() { }
    @Test void releaseTwiceCreditsOnce() { }
    @Test void capturedReservationCannotBeReleased() { /* capture then release: still CAPTURED, balance unchanged */ }
    @Test void releasedReservationCannotBeCaptured() { }
}
```

Tests that create sagas whose settlement must not run yet: no settlement consumer exists until Task 10, so the saga stays in `SETTLEMENT_SENT`. After Task 10, `SagaFlowToSettlementIT.validPaymentReaches…` must assert "SETTLEMENT_SENT appears in history" rather than "current state is SETTLEMENT_SENT". Write it that way now.

- [ ] **Step 2: Run and see them fail.** `./mvnw verify -Dit.test='SagaFlowToSettlementIT,BalanceParticipantIT' -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run and see them pass**, then run the full `./mvnw verify`.
- [ ] **Step 5: Commit** — `git add -A && git commit -m "feat(saga): orchestrator transitions, validation and balance participants"`

---

### Task 9: Mock settlement service

**Files:**
- Create: `db/migration/V3__mock_settlement.sql`, `settlement/mock/{MockSettlementController,MockSettlementStore,MockSettlementProperties}.java`
- Test: `settlement/mock/MockSettlementIT.java`

**Interfaces:**
- Produces HTTP (hidden from OpenAPI with `@Hidden`), base path `/mock-settlement`:
  - `POST /settlements/{key}` body `{"amountCents": n}` → `200 {"status":"SETTLED"|"REJECTED"}` or `503`
  - `GET /settlements/{key}` → `200 {"status":"SETTLED"|"REJECTED"|"IN_FLIGHT"|"NEVER_SEEN"}`
  - `POST /settlements/{key}/cancel` → `200 {"status":"CANCELLED"|"ALREADY_SETTLED"|"ALREADY_REJECTED"|"IN_FLIGHT"}`
- Property `mock-settlement.hang` (default `5s`).

```sql
CREATE TABLE mock_settlement (
  settlement_key text PRIMARY KEY,
  status text NOT NULL CHECK (status IN ('SETTLED','REJECTED','IN_FLIGHT','CANCELLED')),
  amount_cents bigint, updated_at timestamptz NOT NULL
);
CREATE TABLE mock_settlement_probe (
  settlement_key text PRIMARY KEY, settle_calls int NOT NULL DEFAULT 0, queried boolean NOT NULL DEFAULT false
);
```

Behaviour of `settle(key, amountCents)` by `amountCents % 100` (§8). An existing row always wins: `SETTLED` returns SETTLED, `REJECTED` or `CANCELLED` returns REJECTED.

| `% 100` | Behaviour |
|---|---|
| 66 | insert `REJECTED`, return REJECTED |
| 77 | insert `SETTLED`, then sleep `hang`, then return SETTLED (the caller times out first) |
| 88 | if probe `queried = false`: sleep `hang`, insert nothing, return 503. Otherwise settle normally. |
| 99 | increment probe `settle_calls`. While ≤ 2 return 503. Otherwise settle normally. |
| other | insert `SETTLED`, return SETTLED |

Insert with `ON CONFLICT (settlement_key) DO NOTHING`, then read the row to decide the answer. That makes settle and cancel linearizable per key. `query` upserts the probe with `queried = true` and returns the row status (`CANCELLED` is reported as `REJECTED`), or `NEVER_SEEN`. `cancel` inserts `CANCELLED` with `ON CONFLICT DO NOTHING`, then maps the row: `CANCELLED`→CANCELLED, `SETTLED`→ALREADY_SETTLED, `REJECTED`→ALREADY_REJECTED, `IN_FLIGHT`→IN_FLIGHT.

- [ ] **Step 1: Write the failing tests** (the test profile sets `mock-settlement.hang=800ms`; use a `RestClient` with a 300ms read timeout)

```java
class MockSettlementIT extends IntegrationTest {
    @Test void defaultSettlesAndDedupesOnKey() { /* two settles same key, both SETTLED, one row */ }
    @Test void amount66Rejects() { }
    @Test void amount77RecordsSettledButAnswersAfterTimeout() { /* settle → ResourceAccessException; query → SETTLED */ }
    @Test void amount88DropsUntilQueried() { /* settle times out; query NEVER_SEEN; settle → SETTLED */ }
    @Test void amount99FailsTwiceThenSettles() { /* 503, 503, SETTLED */ }
    @Test void cancelOfUnknownKeyFencesLaterSettle() { /* cancel CANCELLED; settle REJECTED; query REJECTED */ }
    @Test void cancelOfSettledKeyIsAlreadySettled() { }
    @Test void cancelOfRejectedKeyIsAlreadyRejected() { }
    @Test void cancelOfInFlightKeyIsInFlight() { /* insert IN_FLIGHT row directly */ }
}
```

- [ ] **Step 2: Run and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run and see them pass.**
- [ ] **Step 5: Commit** — `git add -A && git commit -m "feat(settlement): in-process mock with settle, query and cancel by key"`

---

### Task 10: Settlement participant with retry and circuit breaker

**Files:**
- Create: `settlement/{SettlementClient,HttpSettlementClient,SettleResult,QueryResult,CancelResult,SettlementUnavailableException,SettlementProperties}.java`, `participant/{SettlementCommandListener,SettlementParticipant,SettlementResilience}.java`
- Test: `participant/SettlementParticipantTest.java`, `saga/SagaEndToEndIT.java`, `support/FaultInjectingSettlementClient.java`
- Modify: `support/TestClockConfig.java` (register the fault-injecting client), `support/IntegrationTest.java` (`@BeforeEach` reset)

**Interfaces:**
- Consumes: `OutboxWriter`, `SagaMessage.SettlePayment`, mock HTTP contract from Task 9
- Produces:
  - `interface SettlementClient { SettleResult settle(String key, long amountCents); QueryResult query(String key); CancelResult cancel(String key); }`
  - `enum SettleResult { SETTLED, REJECTED }`, `enum QueryResult { SETTLED, REJECTED, IN_FLIGHT, NEVER_SEEN }`, `enum CancelResult { CANCELLED, ALREADY_SETTLED, ALREADY_REJECTED, IN_FLIGHT }`
  - `SettlementUnavailableException` (unchecked), thrown by `HttpSettlementClient` on connect/read timeout and on 5xx. `RestClient` over `JdkClientHttpRequestFactory` with read timeout `settlement.timeout` (2s), connect timeout 1s, base URL `settlement.base-url` (default `http://localhost:8080/mock-settlement`).
  - `SettlementResilience` builds one `Retry` (max `settlement.retry.max-attempts`=3, `IntervalFunction.ofExponentialRandomBackoff(500ms, 2.0, 0.2)`, retry only on `SettlementUnavailableException`) and one `CircuitBreaker` (COUNT_BASED, window 10, failure rate 50, minimum calls 5, open 10s, records `SettlementUnavailableException`). Retry wraps the breaker.
  - `SettlementParticipant.settle(SettlePayment cmd)`, `@Transactional` around the outbox write only (the HTTP call happens before the transaction opens): SETTLED → `SettlementConfirmed`, REJECTED → `SettlementRejected`, `SettlementUnavailableException` or `CallNotPermittedException` → `SettlementOutcomeUnknown`
  - `SettlementCommandListener` on `settlement.commands` (group `settlement`)
  - Test support: `FaultInjectingSettlementClient` is a `@Primary` bean registered in `TestClockConfig`, delegating to `HttpSettlementClient`. It has `AtomicBoolean unreachable` (throws `SettlementUnavailableException` when set) and `ConcurrentHashMap<String, AtomicInteger> queryCallsByKey`.
  - `IntegrationTest` `@BeforeEach`: `circuitBreaker.reset()`, `faults.unreachable.set(false)`, `dispatcher.resume()`. Without the breaker reset, parked-saga tests open the shared breaker and break later tests.

- [ ] **Step 1: Write the failing tests**

```java
class SettlementParticipantTest {   // Mockito OutboxWriter, stub SettlementClient, near-zero backoff
    @Test void rejectionIsNotRetried() { /* client called once; appends SettlementRejected */ }
    @Test void timeoutsRetryThreeTimesThenReportUnknown() { /* 3 calls; appends SettlementOutcomeUnknown; never SettlementRejected */ }
    @Test void openCircuitReportsUnknownWithoutCalling() { /* breaker.transitionToOpenState(); 0 calls; SettlementOutcomeUnknown */ }
    @Test void transientFailureThenSuccessConfirms() { /* fail, fail, SETTLED → SettlementConfirmed */ }
}

@ExtendWith(OutputCaptureExtension.class)
class SagaEndToEndIT extends IntegrationTest {
    @Test void happyPathReachesDoneAndCaptures() { /* HAPPY_150_00 on newAccount: DONE, reservation CAPTURED, balance -15000 */ }
    @Test void amount66RejectsAndReleases() { /* REJECTED, reason SETTLEMENT_REJECTED, reservation RELEASED, balance restored */ }
    @Test void amount77ParksWithoutCompensating() {
        // await SETTLEMENT_UNKNOWN; reservation HELD; no ReleaseReservation row in outbox for the saga
    }
    @Test void amount99RetriesAndReachesDone() { /* DONE, history never contains SETTLEMENT_UNKNOWN */ }
    @Test void logsNeverContainTheFullBarcode(CapturedOutput out) {
        // run the happy path, then: assertThat(out.getAll()).doesNotContain(parsedBarcode).doesNotContain(digitsOf(linha))
    }
}
```

- [ ] **Step 2: Run and see them fail.**
- [ ] **Step 3: Implement.** Update `SagaFlowToSettlementIT` if it asserts the current state instead of history.
- [ ] **Step 4: Run and see them pass**, then the full `./mvnw verify`.
- [ ] **Step 5: Commit** — `git add -A && git commit -m "feat(settlement): participant with retry, circuit breaker and parking"`

---

### Task 11: Reconciliation job

**Files:**
- Create: `reconciliation/{ReconciliationJob,ReconciliationProperties}.java`
- Modify: `saga/SagaRepository.java` (add `claimDue`)
- Test: `reconciliation/ReconciliationIT.java`

**Interfaces:**
- Consumes: `SagaOrchestrator.apply`, `SagaOrchestrator.recordInconclusive`, `SettlementClient`, `Clock`
- Produces:
  - `List<Saga> SagaRepository.claimDue(Instant now, Duration staleAfter, Duration lease, int limit)` runs one statement in its own transaction:

```sql
UPDATE saga SET next_attempt_at = :now + :lease
WHERE id IN (
  SELECT id FROM saga
  WHERE (state = 'SETTLEMENT_UNKNOWN' AND next_attempt_at <= :now)
     OR (state = 'SETTLEMENT_SENT' AND updated_at <= :now - :staleAfter
         AND (next_attempt_at IS NULL OR next_attempt_at <= :now))
  ORDER BY next_attempt_at NULLS FIRST
  LIMIT :limit
  FOR UPDATE SKIP LOCKED)
RETURNING *
```

  - `int ReconciliationJob.runOnce()` returns sagas handled. `@Scheduled(fixedDelayString = "${reconciliation.interval:5s}")` wrapper active only when `reconciliation.enabled=true` (default true). Properties: `stale-after` 30s, `lease` 30s, `batch` 20.
  - Decision per claimed saga, outside any transaction (§7 Reconciliation job):

| `query(K)` | Before `deadlineAt` | At/after `deadlineAt` |
|---|---|---|
| SETTLED | apply `SETTLEMENT_CONFIRMED` | same |
| REJECTED | apply `SETTLEMENT_REJECTED` | same |
| IN_FLIGHT | `recordInconclusive` | same |
| NEVER_SEEN | apply `SETTLEMENT_NOT_SEEN` | `cancel(K)`: CANCELLED → `SETTLEMENT_CANCELLED`, ALREADY_SETTLED → `SETTLEMENT_CONFIRMED`, ALREADY_REJECTED → `SETTLEMENT_REJECTED`, IN_FLIGHT → `recordInconclusive` |
| `SettlementUnavailableException` | `recordInconclusive` | `recordInconclusive`, log at ERROR "past deadline, settlement unreachable, funds held" |

- [ ] **Step 1: Write the failing tests** (the test profile disables the schedule; drive with `job.runOnce()` and `clock.advance`. `runOnce()` may also pick up parked sagas left by other test classes, so assert only on this test's sagas.)

```java
class ReconciliationIT extends IntegrationTest {
    @Test void parked77ReconcilesToDoneAndCaptures() { }                          // §10.3
    @Test void queryRejectedMovesToRejectedAndReleases() { /* force mock row REJECTED for the key */ }
    @Test void inFlightStaysParkedWithBackoff() { /* mock row IN_FLIGHT; attempts 1; next_attempt_at == now + 10s */ }
    @Test void amount88NeverSeenResendsSameKeyAndReachesDone() {                   // §10.4
        // await SETTLEMENT_UNKNOWN; runOnce(); await DONE; resendCount == 1; settlement_key unchanged
        // mock_settlement has exactly one row for the key
    }
    @Test void resendSkippedWhileSettlePaymentStillUnsent() { /* park a saga; dispatcher.pause(); orchestrator.apply(id, SETTLEMENT_NOT_SEEN) twice; exactly one PENDING SettlePayment row for the saga; resume() */ }
    @Test void pastDeadlineNeverSeenCancelsAndReleases() {                         // §10.5
        // unreachable=true until parked; clock.advance(31m); unreachable=false; runOnce()
        // REJECTED, reason SETTLEMENT_ABANDONED, reservation RELEASED, mock row CANCELLED
    }
    @Test void delayedSettleAfterCancelIsRejectedAndSagaStaysRejected() { /* after the above, client.settle(K) == REJECTED; publish SettlementRejected; state still REJECTED, balance credited once */ }
    @Test void pastDeadlineUnreachableStaysParkedWithFundsHeld() { /* REJECTED never reached; reservation HELD; attempts incremented */ }
    @Test void staleSettlementSentIsSwept() {
        // insert directly (SQL): saga in SETTLEMENT_SENT with key, HELD reservation on newAccount, NO outbox row (as if the participant crashed)
        // runOnce() → not claimed; clock.advance(31s); runOnce() → NEVER_SEEN → resend → await DONE
    }
    @Test void doubleCompensationDoesNotDoubleCredit() { /* REJECTED via .66, then apply SETTLEMENT_CANCELLED and BalanceParticipant.release again → balance credited once */ }
    @Test void concurrentRunsClaimDisjointSagas() { /* park 5 sagas (.77); two threads call runOnce together; each of the 5 keys has queryCallsByKey == 1 */ }
    @Test void statusShowsAttemptsResendCountAndDeadline() { }
}
```

- [ ] **Step 2: Run and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run and see them pass**, then the full `./mvnw verify`.
- [ ] **Step 5: Commit** — `git add -A && git commit -m "feat(reconciliation): resolve parked sagas, resend on never-seen, fence on give-up"`

---

### Task 12: Docker image, full Compose stack, smoke script

**Files:**
- Create: `Dockerfile`, `.dockerignore`, `smoke.sh`
- Modify: `compose.yaml` (add `app`)

**Interfaces:**
- Consumes: all endpoints, `DemoBoletos` literals (copy into `smoke.sh`)

- [ ] **Step 1: Write the `Dockerfile`**

Two stages. Build stage `eclipse-temurin:21-jdk`: copy `mvnw`, `.mvn`, `pom.xml`, run `./mvnw -q -B dependency:go-offline`, copy `src`, run `./mvnw -q -B -DskipTests package`. Runtime stage `eclipse-temurin:21-jre`: copy the jar, `ENTRYPOINT ["java","-jar","/app/app.jar"]`. `.dockerignore`: `target`, `.git`, `docs`.

- [ ] **Step 2: Add the `app` service**

`build: .`, port `8080:8080`, env `DB_HOST=postgres`, `KAFKA_BOOTSTRAP=kafka:9092`, `depends_on` postgres and kafka with `condition: service_healthy`, healthcheck `curl -fs localhost:8080/actuator/health` (install `curl` in the runtime stage, or use `wget` if the base image ships it).

- [ ] **Step 3: Write `smoke.sh`**

`set -euo pipefail`, `BASE=${BASE:-http://localhost:8080}`. It needs only `curl` and `grep`/`sed` (no `jq`). It runs, printing each status change as it happens:
1. Inquiry of `HAPPY_150_00` (prints the JSON).
2. Pay `HAPPY_150_00` → poll until `DONE`.
3. Pay `REJECT_150_66` → poll until `REJECTED`.
4. Pay `PARK_150_77` → print `SETTLEMENT_UNKNOWN` when seen, poll until `DONE`.
5. Pay `RESEND_150_88` → poll until `DONE`, print the resend count.
6. Replay step 2 with the same key → assert the same workflowId.

Each poll gives up after 60s and exits non-zero. Each payment uses a fresh `Idempotency-Key` (`uuidgen` or `cat /proc/sys/kernel/random/uuid`).

- [ ] **Step 4: Verify the cold start** (hard acceptance criterion, §13)

```bash
docker compose down -v --remove-orphans
docker image rm processo-itau-app 2>/dev/null || true
docker compose up --build -d
timeout 180 sh -c 'until docker compose ps app | grep -q healthy; do sleep 3; done'
./smoke.sh
```

Expected: every step prints its terminal state and the script exits 0. The `.77` step reaches `DONE` within about 15–20s of its POST. Also open `http://localhost:8080/swagger-ui.html` (`curl -fsI`) → 200.

- [ ] **Step 5: Tear down and commit**

```bash
docker compose down -v
git add -A && git commit -m "build: dockerfile, full compose stack and smoke tour"
```

---

### Task 13: README with diagrams, mocked services, contracts and assumptions

**Files:**
- Create: `README.md`
- Test: `src/test/java/com/boletopay/ReadmeTest.java` (unit test reading `README.md`)

**Interfaces:**
- Consumes: spec §5, §7, §8, §9, §10, §11, §13. `DemoBoletos`. The mock HTTP contract from Task 9. `ApiError`/`BoletoReason` enums.

The README is the reviewer's primary document. Sections, in this order:

1. **What this is**: one paragraph, plus the thesis sentence from spec §1.
2. **Run it**: `docker compose up --build`, `./smoke.sh`, Swagger URL, the seeded accounts table (`ACC-001` R$ 1,000,000.00, `ACC-002` R$ 100.00), and Docker/Testcontainers notes (Docker Engine 29 needs Testcontainers ≥ 1.21.4).
3. **Demo boletos**: table of every `DemoBoletos` literal, its amount, the magic-value behaviour and the expected final state (spec §8), plus copy-paste `curl` for inquiry, payment and status.
4. **Architecture**: both C4 diagrams copied from spec §9, the single-writer paragraph, the Kafka topology table, and the outbox read cycle with the alternatives table (polling chosen, CDC named as the production path).
5. **The saga**: states table, transitions block, and all sequence diagrams §10.0–§10.6, copied verbatim from the spec.
6. **Computed vs mocked**: spec §5 verbatim (computed table, mocked table, deliberately absent table, design note).
7. **Mocked services, their contracts and what we assumed.** One subsection per mock, each with *Why it is mocked*, *Contract* and *Assumptions*:
   - **Settlement service** (`/mock-settlement`, in-process HTTP, real network timeouts).
     - Contract: the three endpoints with request/response bodies and every status value (from Task 9), and the magic-value table.
     - Assumptions, each stated as a requirement a real settlement provider would have to meet:
       - accepts a **client-minted idempotency key** (our settlement key `stl-{sagaId}`) on `settle`, and executes each key at most once, however many times it is sent;
       - offers **query by that key**, and the answer is durable and authoritative (`NEVER_SEEN` means no request with that key has reached it so far);
       - offers **cancel by key**, atomic with `settle` for the same key, and a cancelled key is rejected forever;
       - a business rejection is an explicit response, distinguishable from a transport failure (timeout or 5xx);
       - retains key records for at least the settlement window (30 min);
       - settlement is all-or-nothing per key (no partial amounts).
     - What happens if a real provider lacks one of these: no query means we cannot reconcile and parked sagas need manual resolution; no cancel means we can never safely refund after the deadline; no idempotency key means retries risk paying twice.
   - **Beneficiário registry** (in-process `MockBeneficiarioRegistry`).
     - Contract: `Beneficiario resolve(ParsedBoleto)`.
     - Assumptions: in reality a CIP/SPB lookup. Data is deterministic pseudo-data per bank code or segment, not real. Failure modes of a real registry (unavailable, unregistered boleto) are not modelled.
   - **Payer ledger** (`account`/`reservation` tables).
     - Contract: reserve, capture and release per saga, as in spec §7 "Reservation lifecycle".
     - Assumptions: single currency (BRL), no overdraft, available balance is the stored balance (holds are debited at reservation), the seeded accounts are the only ones.
   - **Infrastructure assumptions**: Kafka gives at-least-once delivery and per-key ordering, Postgres is the single source of truth, and the clock is trusted (deadline arithmetic).
8. **Boleto validation**: spec §6 summary, every `BoletoReason` and `ApiError` with its HTTP status, and the verification sources recorded in Task 2.
9. **Idempotency**: the three layers from spec §7.
10. **Testing**: how to run (`./mvnw verify`), and a map from each required case in spec §12 to the test class that covers it.
11. **Not built**: spec §2 non-goals, plus the production notes (CDC outbox, idempotency-key expiry, partitioned dispatchers).

- [ ] **Step 1: Write the failing check**

```java
class ReadmeTest {
    String readme = Files.readString(Path.of("README.md"));
    @Test void containsEveryDemoCode() { for (String c : DemoBoletos.ALL) assertThat(readme).contains(c); }
    @Test void documentsSettlementAssumptions() {
        assertThat(readme).contains("idempotency key").contains("query by").contains("cancel by key");
    }
    @Test void hasAllDiagrams() { assertThat(Pattern.compile("```mermaid").matcher(readme).results().count()).isEqualTo(9); }
}
```

(Add `static final List<String> ALL` to `DemoBoletos`.)

- [ ] **Step 2: Run and see it fail** — `./mvnw test -Dtest=ReadmeTest`. Expected: `NoSuchFileException`.

- [ ] **Step 3: Write `README.md`** per the outline above. Copy diagrams from the spec as they are. Do not redraw them.

- [ ] **Step 4: Verify the Mermaid blocks parse**

Use the headless parse procedure from the spec's history (jsdom + `mermaid@11` `parse()` in a scratch dir under `/tmp`, `npm install --cache ./npmcache`). Expected: 9/9 OK. Delete the scratch dir.

- [ ] **Step 5: Run and see it pass** — `./mvnw test -Dtest=ReadmeTest`. Expected: PASS.

- [ ] **Step 6: Final full verification** — `./mvnw verify` green, then repeat Task 12 Step 4 (cold start + `./smoke.sh`) once more against the final tree.

- [ ] **Step 7: Commit** — `git add -A && git commit -m "docs: README with architecture, mocked service contracts and assumptions"`
