# Multi-Module Services Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Split the single Spring Boot app into a Maven multi-module monorepo where payment, balance, settlement and the mock settlement provider run as four containers, while an `all-in-one` module keeps every existing integration test running in one process.

**Architecture:** One parent POM aggregates `shared`, `payment`, `balance`, `settlement`, `mock-settlement` and `all-in-one`. Each service module is a library jar plus an executable `exec` jar with its own `*ServiceApplication`. Each service gets its own Postgres database with its own outbox. `all-in-one` depends on all four, excludes their application classes, runs everything against one database with one outbox, and owns the ITs, `ArchitectureTest` and `ReadmeTest`. Payment reaches balance over HTTP in both layouts. In `all-in-one` it calls itself on `localhost`, the same way settlement already reaches the mock.

**Tech Stack:** Java 21, Spring Boot 3.3.13, Maven multi-module, Spring Kafka, Postgres 16, Flyway, Resilience4j, JUnit 5, ArchUnit, Testcontainers 1.21.4, Docker Compose v2.

**Spec:** none. Decisions come from the design discussion and are listed under Global Constraints.

## Global Constraints

- Java packages do not change. `com.boletopay.payment..` stays `com.boletopay.payment..` in whichever module it lands. That is what keeps `ArchitectureTest` and the ITs valid with no rewrite.
- Modules (directory = artifactId): `shared`, `payment`, `balance`, `settlement`, `mock-settlement`, `all-in-one`. Version `0.0.1`, groupId `com.boletopay`. The parent stays `spring-boot-starter-parent` 3.3.13 with `<packaging>pom</packaging>`.
- Module dependencies: `payment`, `balance` and `settlement` depend on `shared`. `mock-settlement` depends on nothing in the project. No service module depends on another service module. `all-in-one` depends on all five.
- `spring-boot-maven-plugin` `repackage` runs with `<classifier>exec</classifier>` in the four service modules only, so the plain jar stays a usable dependency.
- Flyway version namespaces (the schema is squashed and history restarts, which is acceptable because nothing is in production):
  - `shared`: `db/migration/outbox/V1__outbox.sql`
  - `payment`: `db/migration/payment/V100__saga.sql`
  - `balance`: `db/migration/balance/V200__account_and_reservation.sql`
  - `mock-settlement`: `db/migration/mocksettlement/V400__mock_settlement.sql`
  - `settlement` has no tables of its own, only the outbox.
- Databases in compose: `payment`, `balance`, `settlement`, `mocksettlement` on one Postgres 16, created by `docker/postgres/init.sql`. `all-in-one` uses one database (`boletopay`) with every location.
- Topics: `payment.commands` (validation only), `balance.commands` (new), `settlement.commands`, `payment.events`, `payment.dlq`. 3 partitions each, created by every service through `shared`'s `KafkaConfig`.
- Balance HTTP API (internal, `@Hidden` from springdoc):
  - `GET /internal/accounts/{id}` answers `204` or `404`.
  - `GET /internal/reservations/{sagaId}` answers `200 {"status":"HELD"}` or `404`. DECLINED is `404`.
- Payment's balance client: property `payment.balance.base-url` (default `http://localhost:8080`), connect timeout 500ms, read timeout 1s. Any I/O error, timeout or `5xx` becomes `BalanceUnavailableException`.
- With balance unavailable, `POST /api/v1/payments` answers `503` with reason `BALANCE_UNAVAILABLE` and creates no saga and no idempotency row. `GET /api/v1/payments/status` answers `200` with `reservation: "UNKNOWN"`.
- Compose host ports: payment `8080`, balance `8081`, settlement `8082`, mock-settlement `8083`. Every container listens on `8080` inside.
- Commit style: `<scope>: <imperative summary>`, body wrapped at 80, ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Scopes: `build`, `shared`, `payment`, `balance`, `settlement`, `mock`, `infra`, `docs`.
- After every task, `./mvnw verify` from the root is green, unless the task says otherwise.

## Review Focus

1. **Balance down during `POST /payments`:** no saga row and no `idempotency_key` row, so the client's retry with the same `Idempotency-Key` succeeds once balance is back (test in Task 4).
2. **Balance hangs (`docker pause`):** `POST` gives up after the 1s read timeout with `503` and does not hang the request thread (test in Task 4).
3. **Service application classes on the `all-in-one` classpath:** exactly one `Clock`, one `OutboxDispatcher` and one `OutboxPoller` bean, with no double scheduling (test in Task 6).
4. **A service started alone:** every bean it needs exists without the other contexts. For example, mock-settlement's `Clock` and payment's `AccountDirectory` (one standalone IT per service in Task 6).
5. **Payment killed between commit and publish:** after restart, its own outbox publishes the pending rows and the saga reaches `DONE` (scenario in Task 8).

---

### Task 1: Parent POM and `all-in-one` module

Pure move: the current app becomes the `all-in-one` module.

**Files:**
- Modify: `pom.xml` (becomes the parent: `<packaging>pom</packaging>`, `<modules><module>all-in-one</module></modules>`, versions and plugin config in `dependencyManagement` and `pluginManagement`, test deps `spring-boot-starter-test` and `archunit-junit5` in `<dependencies>`)
- Create: `all-in-one/pom.xml` (all of today's dependencies, surefire and failsafe executions)
- Move: `src/` to `all-in-one/src/` (`git mv`)
- Modify: `all-in-one/src/test/java/com/boletopay/ReadmeTest.java` (reads `Path.of("..", "README.md")`)
- Modify: `Dockerfile` (copies `all-in-one/`, jar path `all-in-one/target/all-in-one-0.0.1.jar`)

- [ ] **Step 1:** `git mv src all-in-one/src`, then write both POMs.
- [ ] **Step 2: Verify.** Run `./mvnw verify`. Expected: BUILD SUCCESS with the same test count as `main` (compare the Surefire and Failsafe summaries).
- [ ] **Step 3: Verify the image.** Run `docker compose up --build -d && ./smoke.sh`. Expected: exit 0.
- [ ] **Step 4: Commit** `build: move the app into an all-in-one module`

### Task 2: `shared` module

**Files:**
- Create: `shared/pom.xml` (spring-kafka, spring-jdbc, spring-tx, jackson-databind, spring-boot-autoconfigure for `@ConfigurationProperties` and `DurationStyle`, slf4j; tests need spring-kafka-test only if `KafkaConfigTest` uses it)
- Move: `all-in-one/src/main/java/com/boletopay/shared/**` to `shared/src/main/java/com/boletopay/shared/**`
- Move tests: `KafkaConfigTest`, `MessageCodecTest`, `OutboxDispatcherTest`, `MaskingTest` to `shared/src/test/java/...`. `OutboxDispatcherIT` stays in `all-in-one`.
- Modify: `pom.xml` (add the module), `all-in-one/pom.xml` (depends on `shared`)

**Interfaces:**
- Produces: artifact `com.boletopay:shared:0.0.1`, same packages as today.

- [ ] **Step 1:** Move the files and write `shared/pom.xml`.
- [ ] **Step 2: Verify.** Run `./mvnw verify`. Expected: green, and `shared` runs its 4 test classes.
- [ ] **Step 3: Commit** `build: extract the shared module`

### Task 3: Squash migrations into per-module namespaces

The migrations stay physically in `all-in-one` for now and move with their modules in Task 5.

**Files:**
- Delete: `all-in-one/src/main/resources/db/migration/V1__outbox.sql` to `V10__reservation_follow_up.sql`
- Create: `db/migration/outbox/V1__outbox.sql` with today's V1 unchanged
- Create: `db/migration/payment/V100__saga.sql` with `saga`, `saga_transition`, `idempotency_key`, and index `saga_reconcilable ON saga (next_attempt_at) WHERE next_attempt_at IS NOT NULL` (the V10 shape)
- Create: `db/migration/balance/V200__account_and_reservation.sql` with `account`, `reservation` (status check includes `DECLINED`) and the seed `('ACC-001', 100000000), ('ACC-002', 10000)`
- Create: `db/migration/mocksettlement/V400__mock_settlement.sql` with `mock_settlement` including V8's `accepted_at` and `outcome`, plus `mock_settlement_probe`
- Modify: `all-in-one/src/main/resources/application.yml` to set `spring.flyway.locations: classpath:db/migration/outbox,classpath:db/migration/payment,classpath:db/migration/balance,classpath:db/migration/mocksettlement`
- Test: `all-in-one/src/test/java/com/boletopay/ApplicationContextIT.java`

- [ ] **Step 1: Write the failing test** in `ApplicationContextIT`:

```java
@Test
void appliesEveryModuleMigrationInOrder() {
  assertThat(jdbc.queryForList(
      "SELECT version FROM flyway_schema_history WHERE success ORDER BY installed_rank", String.class))
      .containsExactly("1", "100", "200", "400");
}
```

- [ ] **Step 2:** Run `./mvnw -pl all-in-one verify -Dit.test=ApplicationContextIT`. Expected: FAIL (versions 1 to 10).
- [ ] **Step 3:** Write the four scripts by folding V1 to V10 into their final shape. Drop the data fix-ups (the `UPDATE`s in V5, V7, V9, V10).
- [ ] **Step 4: Verify.** Run `./mvnw verify`. Expected: green. Hibernate `validate` together with the ITs proves the squashed schema matches the entities. Run `docker compose down -v` before the next compose run, because the old volume has the old history.
- [ ] **Step 5: Commit** `build: squash migrations into one baseline per module`

### Task 4: Payment reaches balance over HTTP

Main paths are under `all-in-one/src/main/java/com/boletopay/`, and test paths are under `all-in-one/src/test/java/com/boletopay/`. Task 6 moves them.

**Files:**
- Create: `balance/adapter/in/web/BalanceQueryController.java` (`@Hidden`, the two endpoints from Global Constraints, uses `BalanceQueriesUseCase`)
- Create: `payment/application/port/in/BalanceUnavailableException.java` (`RuntimeException`; lives in `port.in` so the web adapter may catch it)
- Create: `payment/adapter/out/balance/BalanceHttpClient.java`, `HttpAccountDirectory.java`, `HttpReservationStatusQuery.java`
- Create: `payment/config/BalanceClientProperties.java`: `@ConfigurationProperties("payment.balance") record BalanceClientProperties(@DefaultValue("http://localhost:8080") String baseUrl, @DefaultValue("500ms") Duration connectTimeout, @DefaultValue("1s") Duration readTimeout)`
- Delete: `payment/adapter/out/balance/InProcessAccountDirectory.java`, `InProcessReservationStatusQuery.java`
- Modify: `GetPaymentStatusService.status` (catches `BalanceUnavailableException` and uses `"UNKNOWN"`), `ApiExceptionHandler` (`BalanceUnavailableException` → `503`, reason `BALANCE_UNAVAILABLE`), `ApiError` (adds `BALANCE_UNAVAILABLE`)
- Modify: `IntegrationTest.properties` (registers `payment.balance.base-url` = `http://localhost:" + PORT`), `OpenApiIT` (also `.doesNotContain("/internal")`)
- Test: `all-in-one/src/test/java/com/boletopay/balance/adapter/in/web/BalanceQueryControllerIT.java`, `.../payment/adapter/out/balance/HttpAccountDirectoryTest.java`, `.../payment/application/service/GetPaymentStatusServiceTest.java`, `.../payment/adapter/in/web/PaymentApiIT.java`

**Interfaces:**
- Produces: `BalanceHttpClient(BalanceClientProperties props)` with `boolean accountExists(String id)` and `Optional<String> reservationStatus(UUID sagaId)`. Both throw `BalanceUnavailableException` on I/O error, timeout or `5xx`.
- Ports unchanged: `AccountDirectory.exists(String): boolean`, `ReservationStatusQuery.statusOf(UUID): Optional<String>`.

- [ ] **Step 1: Write the failing tests.**

```java
// BalanceQueryControllerIT extends IntegrationTest
@Test void knownAccountIs204()      // newAccount(1) → GET /internal/accounts/{id} → 204
@Test void unknownAccountIs404()    // "ACC-nope" → 404
@Test void declinedReservationIs404() // saga declined for insufficient funds → GET /internal/reservations/{sagaId} → 404

// HttpAccountDirectoryTest (no Spring)
@Test void closedPortIsUnavailable()  // base-url http://localhost:<closed port> → assertThatThrownBy(exists).isInstanceOf(BalanceUnavailableException.class)
@Test void silentServerTimesOut()     // a ServerSocket that accepts and never answers, readTimeout 200ms → throws within 1s
@Test void serverErrorIsUnavailable() // a com.sun.net.httpserver.HttpServer answering 500 → throws

// GetPaymentStatusServiceTest
@Test void balanceDownShowsUnknownReservation() // stub query throws → status.reservation() == "UNKNOWN"

// PaymentApiIT
@Test void balanceDownAnswers503AndStoresNothing()
```

For `balanceDownAnswers503AndStoresNothing`, follow the `FaultInjectingSettlementProvider` pattern. Create `support/FaultInjectingAccountDirectory` (wraps `HttpAccountDirectory`; when `public final AtomicBoolean unavailable` is set it throws `BalanceUnavailableException`), register it as `@Primary` in `TestClockConfig`, and reset it in `IntegrationTest.resetSharedFaultState`. The assertions: status `503`, body reason `BALANCE_UNAVAILABLE`, `SELECT count(*) FROM idempotency_key WHERE key = ?` is 0, then clear the flag and resend with the same key → `202`.

- [ ] **Step 2:** Run `./mvnw -pl all-in-one verify -Dtest=HttpAccountDirectoryTest,GetPaymentStatusServiceTest -Dit.test='BalanceQueryControllerIT,PaymentApiIT'`. Expected: FAIL (classes missing).
- [ ] **Step 3:** Implement. `BalanceHttpClient` uses `RestClient` over `JdkClientHttpRequestFactory`, mirroring `HttpSettlementProvider`.
- [ ] **Step 4: Verify.** Run `./mvnw verify`. Expected: green, including `ArchitectureTest` (payment no longer imports balance at all).
- [ ] **Step 5: Commit** `payment: ask balance over HTTP instead of in process`

### Task 5: `balance.commands` topic

**Files:**
- Modify: `shared/.../messaging/Topics.java` (`BALANCE_COMMANDS = "balance.commands"`, and `of` routes `BalanceCommand` there)
- Modify: `shared/.../kafka/KafkaConfig.java` (`NewTopic balanceCommandsTopic()`)
- Modify: `balance/adapter/in/messaging/BalanceCommandListener.java` (`topics = Topics.BALANCE_COMMANDS`)
- Test: `shared/src/test/java/.../kafka/MessageCodecTest.java` or a new `TopicsTest`

- [ ] **Step 1: Write the failing test** `balanceCommandsGoToTheirOwnTopic`: `Topics.of(new ReserveBalance(id, "ACC-001", 1))`, `CaptureReservation` and `ReleaseReservation` each equal `"balance.commands"`, and `Topics.of(new ValidateBarcode(id, "x"))` equals `"payment.commands"`.
- [ ] **Step 2:** Run `./mvnw -pl shared test`. Expected: FAIL.
- [ ] **Step 3:** Implement the three changes. `ValidationCommandListener` keeps `payment.commands`.
- [ ] **Step 4: Verify.** Run `./mvnw verify`. Expected: green.
- [ ] **Step 5: Commit** `balance: consume commands from a topic of its own`

### Task 6: Service modules and standalone applications

**Files:**
- Create: `payment/pom.xml`, `balance/pom.xml`, `settlement/pom.xml`, `mock-settlement/pom.xml`
- Move main code: `com/boletopay/{payment,balance,settlement,mockprovider}/**` to its module. Move migrations: `db/migration/{payment,balance,mocksettlement}` to the matching module, and `db/migration/outbox` to `shared`.
- Move unit tests:
  - `payment`: `BoletoControllerTest`, `PaymentRejectionMappingTest`, `StartPaymentServiceTest`, `GetPaymentStatusServiceTest`, `HttpAccountDirectoryTest`, `BoletoParserTest`, `CheckDigitsTest`, `DemoBoletosTest`, `DueDatesTest`, `TransitionTableTest`, and support `DemoBoletos`, `BoletoTestFactory`, `RealBoletoSamples`, `MutableClock`
  - `settlement`: `SettlementResilienceTest`, `SettlePaymentServiceTest`, `SettlementFollowUpServiceTest`
- `payment/pom.xml` publishes a `test-jar` (`maven-jar-plugin` goal `test-jar`), and `all-in-one` depends on it with `<type>test-jar</type><scope>test</scope>`.
- Create the application classes (in the root package `com.boletopay`, which `layoutIsPortsAndAdapters` already allows): `PaymentServiceApplication`, `BalanceServiceApplication`, `SettlementServiceApplication`, each with `@SpringBootApplication @EnableScheduling @ConfigurationPropertiesScan`. `MockSettlementServiceApplication` has `@SpringBootApplication @ConfigurationPropertiesScan` and its own `@Bean Clock clock()`.
- Create: `shared/src/main/resources/boletopay-shared.yml` with today's `spring.kafka`, `spring.jpa`, `spring.task`, `management` and the `logback-spring.xml` reference. Move `logback-spring.xml` to `shared`.
- Create one `application.yml` per service module with `spring.config.import: classpath:boletopay-shared.yml` (mock-settlement does not import it) and `spring.datasource.url: jdbc:postgresql://${DB_HOST:localhost}:5432/${DB_NAME:<module db>}`. `spring.flyway.locations` is `classpath:db/migration/outbox,classpath:db/migration/<module>`, or only the outbox location for settlement. Also set `settlement.base-url: ${SETTLEMENT_BASE_URL:http://localhost:8083/mock-settlement}` and `payment.balance.base-url: ${BALANCE_BASE_URL:http://localhost:8081}`.
- Modify: `all-in-one/src/main/java/com/boletopay/BoletoPayApplication.java`. Replace `@SpringBootApplication` with `@SpringBootConfiguration @EnableAutoConfiguration @EnableScheduling @ConfigurationPropertiesScan("com.boletopay") @ComponentScan(basePackages = "com.boletopay", excludeFilters = @ComponentScan.Filter(type = FilterType.REGEX, pattern = "com\\.boletopay\\.\\w+ServiceApplication"))`. Its `application.yml` imports `boletopay-shared.yml` and keeps the four Flyway locations.
- Test: `payment/src/test/java/com/boletopay/PaymentServiceIT.java`, `BalanceServiceIT`, `SettlementServiceIT`, `MockSettlementServiceIT` (each `@SpringBootTest(classes = <App>.class, webEnvironment = RANDOM_PORT)` with its own Postgres and, except mock, Kafka Testcontainers). Also `all-in-one/.../ApplicationContextIT.java`.

**Interfaces:**
- Consumes: `BalanceClientProperties` (Task 4), `Topics.BALANCE_COMMANDS` (Task 5).
- Produces: four executable jars `<module>/target/<module>-0.0.1-exec.jar`.

- [ ] **Step 1: Write the failing tests.** Each `*ServiceIT` has `startsAloneAndIsHealthy`, which asserts that `GET /actuator/health` returns `{"status":"UP"}` and that `flyway_schema_history` versions are exactly:
  - payment `["1", "100"]`
  - balance `["1", "200"]`
  - settlement `["1"]`
  - mock `["400"]`

  `ApplicationContextIT` gets `oneOfEachSingleton`, which asserts that `context.getBeanNamesForType(Clock.class)` contains exactly `"clock", "mutableClock"` (in any order), and that `getBeanNamesForType(OutboxDispatcher.class)` and `getBeanNamesForType(PausableOutboxPoller.class)` each have length 1.
- [ ] **Step 2:** Do the moves and write the POMs, application classes and YAML.
- [ ] **Step 3: Verify.** Run `./mvnw verify`. Expected: green. The four `*ServiceIT` pass, all ITs in `all-in-one` pass, and each service module's `target/` holds an `-exec.jar`.
- [ ] **Step 4: Verify the module boundary.** Run `./mvnw -pl payment -am package -DskipTests`. Expected: builds `shared` and `payment` only.
- [ ] **Step 5: Commit** `build: split payment, balance, settlement and mock into modules`

### Task 7: Images and compose

**Files:**
- Modify: `Dockerfile`. Add `ARG MODULE`, copy all POMs and module dirs, and run `RUN --mount=type=cache,target=/root/.m2 ./mvnw -q -B -pl ${MODULE} -am -DskipTests package`. The runtime stage copies `/build/${MODULE}/target/${MODULE}-0.0.1-exec.jar`.
- Create: `docker/postgres/init.sql` (`CREATE DATABASE payment; CREATE DATABASE balance; CREATE DATABASE settlement; CREATE DATABASE mocksettlement;`)
- Modify: `compose.yaml`. Replace `app` with `payment`, `balance`, `settlement` and `mock-settlement`. Each gets `build: { context: ., args: { MODULE: <module> } }`, the env from Global Constraints (`DB_HOST`, `DB_NAME`, `KAFKA_BOOTSTRAP`, `BALANCE_BASE_URL: http://balance:8080`, `SETTLEMENT_BASE_URL: http://mock-settlement:8080/mock-settlement`), the same healthcheck, and `depends_on` only on `postgres` and `kafka`. Mount `./docker/postgres/init.sql` at `/docker-entrypoint-initdb.d/init.sql`.
- Modify: `smoke.sh`. Before step 1, wait until the four `/actuator/health` endpoints (`8080`, `8081`, `8082`, `8083`) answer UP.

- [ ] **Step 1:** Make the changes.
- [ ] **Step 2: Verify.** Run `docker compose down -v && docker compose up --build -d && ./smoke.sh`. Expected: exit 0 with all six steps passing.
- [ ] **Step 3: Verify isolation.** Run `docker compose exec postgres psql -U boletopay -d balance -c '\dt'`. Expected: `account`, `reservation`, `outbox` and `flyway_schema_history` only.
- [ ] **Step 4: Commit** `infra: run each context as its own container`

### Task 8: `chaos.sh`

**Files:**
- Create: `chaos.sh` (same style as `smoke.sh`: needs only `curl`, `grep`, `sed` and `docker compose`, and exits non-zero on the first deviation). Each scenario uses a fresh `Idempotency-Key` and `ACC-001`.

Scenarios and their expected output:

1. **Balance down at the door:** `docker compose stop balance`, then `POST` `HAPPY_150_00` returns `503` with `BALANCE_UNAVAILABLE`. `docker compose start balance`, wait for health, then resend the same key, which returns `202` and reaches `DONE`.
2. **Status survives balance:** with a `DONE` saga from scenario 1, `docker compose stop balance`, then `GET` status returns `200` with `"status":"DONE"` and `"reservation":"UNKNOWN"`. Start balance again.
3. **Settlement down mid-saga:** `docker compose stop settlement`, then `POST` `HAPPY_150_00` returns `202`. Within 10s the saga is `RESERVED_BALANCE` and stays there. `docker compose start settlement`, and the saga reaches `DONE` within 60s.
4. **Payment killed:** `POST` `HAPPY_150_00`, then immediately `docker compose kill payment` and `docker compose start payment`. Wait for health, and the saga reaches `DONE` within 60s.
5. **Provider down:** `docker compose stop mock-settlement`, then `POST` `HAPPY_150_00` returns `202` and the saga reaches `SETTLEMENT_UNKNOWN` (accept timeout 30s). Reservation is `HELD` and the balance is unchanged after the hold. `docker compose start mock-settlement`, and the saga reaches `DONE`.

- [ ] **Step 1:** Write the script.
- [ ] **Step 2: Verify.** Run `docker compose up -d && ./chaos.sh`. Expected: exit 0. Print the elapsed time per scenario, as `smoke.sh` does.
- [ ] **Step 3: Commit** `infra: add chaos scenarios that stop one service at a time`

### Task 9: README

**Files:**
- Modify: `README.md`. Rewrite section 2 ("Run it") for four containers and the port table. Rewrite section 4 ("Architecture") for the module layout, the per-service databases, `balance.commands`, the balance HTTP API and the `all-in-one` test module. Add a short "Chaos" subsection pointing to `chaos.sh`, and update section 10 ("Testing") with the per-module test split. Keep every demo code, the three settlement assumption phrases and the 9 mermaid blocks that `ReadmeTest` checks. If a diagram changes, the count stays at 9.

- [ ] **Step 1:** Edit the README.
- [ ] **Step 2: Verify.** Run `./mvnw -pl all-in-one test -Dtest=ReadmeTest`. Expected: PASS.
- [ ] **Step 3: Commit** `docs: describe the multi-module layout and chaos scenarios`
