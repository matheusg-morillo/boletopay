# Hexagonal / DDD Refactor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Reorganise the boleto payment saga into three bounded contexts (`payment`, `balance`, `settlement`), each with `domain` / `application` / `infrastructure` layers, with no observable behaviour change.

**Architecture:** Pure-Java domain per context; application layer of use cases and caller-owned ports, allowed `@Service` and `@Transactional`; infrastructure adapters (web, Kafka, scheduler, JDBC, HTTP, in-process cross-context adapters). Shared message contracts and outbox in `shared`. ArchUnit enforces the rules.

**Tech Stack:** Java 21, Spring Boot 3.3.13, JdbcTemplate, Spring Kafka, Resilience4j 2.2.0, Testcontainers, ArchUnit (`com.tngtech.archunit:archunit-junit5`, latest 1.x on Maven Central, pinned).

**Spec:** `docs/superpowers/specs/2026-12-14-hexagonal-ddd-refactor-design.md` (behaviour authority remains `docs/superpowers/specs/2025-12-12-boleto-payment-saga-design.md`).

## Global Constraints

- No observable behaviour change: HTTP paths, bodies, status codes, `ApiError` reason codes, Kafka topics and payloads, DB schema, timings, `./smoke.sh` output.
- Existing tests keep their assertions. Only package declarations, imports, injected types and called method names may change. Any other test edit needs a ledgered ruling.
- No new Flyway migration. Existing migrations untouched.
- `domain` packages import nothing from `org.springframework`, `org.apache.kafka`, `com.fasterxml`, `jakarta`, `io.github.resilience4j`, `io.swagger`, `java.sql`, `javax.sql`.
- `application` packages import nothing from `org.springframework.jdbc`, `org.springframework.kafka`, `org.springframework.web`, `org.springframework.http`, `org.apache.kafka`, `com.fasterxml`, `io.github.resilience4j`, `io.swagger`, `jakarta`, nor any `..infrastructure..` package.
- A context's `domain`/`application` never imports another context. Another context's `application` may be imported only from the caller's `infrastructure.adapter` package. `mockprovider` is imported by nothing in `src/main`.
- All original plan constraints still hold: JdbcTemplate with explicit SQL, time only from the injected `Clock` (SQL never `now()`), one Spring test context (no `@MockBean`, no `@TestPropertySource`), Awaitility not sleeps, barcodes logged only via `Masking`, Kafka only via the outbox (DLQ excepted), only `SagaOrchestrator` writes `saga`/`saga_transition`.
- Every commit builds and passes `./mvnw verify` on its own.
- README prose: no em-dashes (—), no "→" in running prose, Mermaid blocks byte-identical unless a class name inside changes.
- Commit trailer: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>` (or the implementing model's name, per the prior ruling on accurate attribution).

## Review Focus

1. **Self-invocation of `@Transactional`.** If a use case calls its own `@Transactional` method, Spring's proxy is bypassed and the idempotency row, saga row and `ValidateBarcode` outbox row stop committing atomically. Expect every transactional entry point to be called through another bean. Pinned in Task 5 by `StartPaymentIT.sagaAndOutboxCommitTogether`.
2. **Consumer-group split on `payment.commands`.** New groups `payment-validation` and `balance` read from `earliest`; each must handle only its own message types and ignore the rest without error or DLQ. Expect one `ValidateBarcode` to be validated once, and one `ReserveBalance` to reserve once. Pinned in Task 4 by `BalanceCommandListenerIT.ignoresValidationCommands` and in Task 5 by the existing end-to-end ITs.
3. **ArchUnit rules passing vacuously.** Rules start with `allowEmptyShould(true)`; a typo in a package pattern would make a rule pass forever. Expect every rule to bite once its package exists. Pinned in Task 6 by switching to `failOnEmptyShould` and by `ArchitectureTest.legacyPackagesAreEmpty`.
4. **Exception-to-HTTP mapping drift.** Moving `ApiException` out of the core means each application rejection needs exactly one web mapping. Expect identical status and `reason` for every case. Pinned in Task 5 by `PaymentRejectionMappingTest.everyRejectionMapsToTheOriginalStatusAndReason`.
5. **Hidden mock endpoints.** After `mockprovider` moves, `/mock-settlement` must stay out of OpenAPI. Pinned by existing `OpenApiIT`.

---

## File structure (target)

```
com.boletopay
├── shared/{domain/Masking, application/EventPublisher, messaging/{SagaMessage,Topics},
│          infrastructure/{outbox/{OutboxWriter,OutboxDispatcher,OutboxProperties},
│                          kafka/{KafkaConfig,MessageCodec,UndecodableMessageException}, ClockConfig}}
├── payment/domain/boleto/{ParsedBoleto,BoletoType,BoletoReason,InvalidBoletoException,CheckDigits,DueDates,BoletoParser}
├── payment/domain/saga/{Saga,SagaState,Trigger,Transition,TransitionTable,Effect,SagaRepository,IdempotencyRepository}
├── payment/application/{StartPayment,InquireBoleto,GetPaymentStatus,ValidateBarcode,SagaOrchestrator,
│                        ReconcileSettlements,PaymentRejection,PaymentRejectedException}
├── payment/application/port/{AccountDirectory,ReservationStatusQuery,SettlementStatusGateway,BeneficiarioRegistry}
├── payment/infrastructure/{web/*, messaging/{PaymentEventListener,ValidationCommandListener},
│                           persistence/{JdbcSagaRepository,JdbcIdempotencyRepository},
│                           scheduling/{ReconciliationScheduler,ReconciliationProperties,SagaProperties},
│                           adapter/{InProcessAccountDirectory,InProcessReservationStatusQuery,
│                                    InProcessSettlementStatusGateway,MockBeneficiarioRegistry},
│                           PaymentConfig}
├── balance/domain/{Reservation,ReservationStatus,AccountRepository,ReservationRepository}
├── balance/application/{ReserveBalance,CaptureReservation,ReleaseReservation,BalanceQueries}
├── balance/infrastructure/{messaging/BalanceCommandListener, persistence/{JdbcAccountRepository,JdbcReservationRepository}}
├── settlement/domain/{SettleResult,QueryResult,CancelResult,SettlementUnavailableException}
├── settlement/application/{port/{SettlementProvider,CallProtection}, SettlePayment, SettlementQueries}
├── settlement/infrastructure/{HttpSettlementProvider,SettlementResilience,SettlementProperties,SettlementCommandListener}
└── mockprovider/{MockSettlementController,MockSettlementStore,MockSettlementProperties}
```

Tests move to the package of the class they exercise; `support/*` stays.

---

### Task 1: ArchUnit rules for the target layout

**Files:**
- Modify: `pom.xml` (test dependency `com.tngtech.archunit:archunit-junit5`, pinned)
- Create: `src/test/java/com/boletopay/ArchitectureTest.java`

**Interfaces:**
- Produces: the rule set every later task must satisfy. Later tasks never weaken a rule; a rule change needs a ledgered ruling.

- [ ] **Step 1: Write `ArchitectureTest`** with `@AnalyzeClasses(packages = "com.boletopay", importOptions = ImportOption.DoNotIncludeTests.class)` and these `@ArchTest` fields, each `.allowEmptyShould(true)` for now:
  - `domainIsFrameworkFree`: `..domain..` must not depend on the domain-forbidden packages in Global Constraints.
  - `applicationHasNoAdapterTech`: `..application..` must not depend on the application-forbidden packages, nor on `..infrastructure..`.
  - `contextsOnlyMeetThroughAdapters`: for each pair of contexts X≠Y among `payment`, `balance`, `settlement`: `com.boletopay.X.(domain|application)..` must not depend on `com.boletopay.Y..`; and `com.boletopay.X.infrastructure..` may depend on `com.boletopay.Y.application..` only from `com.boletopay.X.infrastructure.adapter..`.
  - `nobodyUsesTheMockProvider`: no class outside `com.boletopay.mockprovider..` depends on it.
  - `noCyclesBetweenContexts`: `slices().matching("com.boletopay.(payment|balance|settlement)..")` free of cycles.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=ArchitectureTest`. Expected: PASS (packages empty).
- [ ] **Step 3: Add a deliberately failing temporary class check**: create a scratch class in `com.boletopay.payment.domain` importing `org.springframework.stereotype.Component`, run the test, Expected: FAIL on `domainIsFrameworkFree`; delete the scratch class. (Proves the rules bite.)
- [ ] **Step 4: Commit** — `test: enforce hexagonal layer rules with ArchUnit`.

### Task 2: Shared kernel and the EventPublisher port

**Files:**
- Move: `messaging/{SagaMessage,Topics}` → `shared/messaging/`; `messaging/{MessageCodec,UndecodableMessageException}`, `config/KafkaConfig` → `shared/infrastructure/kafka/`; `outbox/*` → `shared/infrastructure/outbox/`; `config/ClockConfig` → `shared/infrastructure/`; `common/Masking` → `shared/domain/`.
- Create: `shared/application/EventPublisher.java`
- Modify: every caller of `OutboxWriter` (orchestrator, participants) to depend on `EventPublisher`; tests' imports.

**Interfaces:**
- Produces: `interface EventPublisher { void append(SagaMessage message); boolean hasUnsent(UUID sagaId, String messageType); }` implemented by `OutboxWriter` (same semantics: joins the caller's transaction).

- [ ] **Step 1:** Move the classes and update imports; make `OutboxWriter implements EventPublisher`; switch injection sites to `EventPublisher`.
- [ ] **Step 2: Run** `./mvnw verify`. Expected: BUILD SUCCESS, same test counts as before the task (`ArchitectureTest` included).
- [ ] **Step 3: Commit** — `refactor: extract shared kernel and EventPublisher port`.

### Task 3: Settlement context and the mock provider

**Files:**
- Move: `settlement/{SettleResult,QueryResult,CancelResult,SettlementUnavailableException}` → `settlement/domain/`; `settlement/SettlementClient` → `settlement/application/port/SettlementProvider`; `settlement/HttpSettlementClient` → `settlement/infrastructure/HttpSettlementProvider`; `participant/SettlementResilience`, `settlement/SettlementProperties`, `participant/SettlementCommandListener` → `settlement/infrastructure/`; `participant/SettlementParticipant` → `settlement/application/SettlePayment`; `settlement/mock/*` → `mockprovider/`.
- Create: `settlement/application/port/CallProtection.java`, `settlement/application/SettlementQueries.java`
- Modify: `support/FaultInjectingSettlementClient` → implements `SettlementProvider` (rename to `FaultInjectingSettlementProvider`), `support/TestClockConfig`, tests' imports.
- Test: `settlement/application/SettlePaymentTest.java` (moved from `SettlementParticipantTest`)

**Interfaces:**
- Produces:
  - `interface SettlementProvider { SettleResult settle(String key, long amountCents); QueryResult query(String key); CancelResult cancel(String key); }`
  - `interface CallProtection { <T> T protect(Supplier<T> call); }`: throws `SettlementUnavailableException` when the call fails or the circuit is open. Implemented by `SettlementResilience`, which translates Resilience4j's `CallNotPermittedException` into `SettlementUnavailableException` (so `SettlePayment` no longer imports Resilience4j). `SettlementResilience.circuitBreaker()` stays for tests.
  - `SettlePayment.settle(SagaMessage.SettlePayment cmd)`: same behaviour as `SettlementParticipant.settle` (HTTP outside the transaction, `TransactionOperations` around the outbox append only).
  - `SettlementQueries { QueryResult query(String key); CancelResult cancel(String key); }`: unprotected passthrough to the provider, as reconciliation uses the client today.
- Consumes: `EventPublisher` (Task 2).

- [ ] **Step 1:** Move and rename; add `CallProtection` and route `SettlePayment` through it; replace `ReconciliationJob`'s `SettlementClient` dependency with `SettlementQueries` (temporary cross-package use until Task 5).
- [ ] **Step 2: Run** `./mvnw -q test -Dtest='SettlePaymentTest,SettlementResilienceTest'`. Expected: PASS with the moved tests' assertions unchanged (`openCircuitReportsUnknownWithoutCalling` still sees 0 calls and `SettlementOutcomeUnknown`).
- [ ] **Step 3: Run** `./mvnw verify`. Expected: BUILD SUCCESS, same counts.
- [ ] **Step 4: Commit** — `refactor: settlement context and external mock provider`.

### Task 4: Balance context, BalanceQueries and the consumer-group split

**Files:**
- Move: `ledger/AccountRepository`, `ledger/ReservationRepository` → interfaces in `balance/domain/` + `balance/infrastructure/persistence/Jdbc*` implementations; `participant/BalanceParticipant` → `balance/application/{ReserveBalance,CaptureReservation,ReleaseReservation}`.
- Create: `balance/domain/{Reservation,ReservationStatus}`, `balance/application/BalanceQueries.java`, `balance/infrastructure/messaging/BalanceCommandListener.java`
- Modify: `participant/PaymentCommandListener` (validation only, group `payment-validation`); `payment/PaymentController` to use `BalanceQueries` instead of the repositories (temporary until Task 5); README topology table's consumer-group column.
- Test: `balance/infrastructure/messaging/BalanceCommandListenerIT.java`; moved `BalanceParticipantIT` → `balance/application/BalanceIT.java`

**Interfaces:**
- Produces:
  - `enum ReservationStatus { HELD, CAPTURED, RELEASED, DECLINED }`; `record Reservation(UUID id, UUID sagaId, String accountId, long amountCents, ReservationStatus status)`.
  - `ReserveBalance.reserve(SagaMessage.ReserveBalance)`, `CaptureReservation.capture(SagaMessage.CaptureReservation)`, `ReleaseReservation.release(SagaMessage.ReleaseReservation)`: behaviour identical to `BalanceParticipant`, including the DECLINED dedupe.
  - `BalanceQueries { boolean accountExists(String accountId); Optional<String> visibleReservationStatus(UUID sagaId); }`: the second returns empty when there is no row or the row is `DECLINED` (the rule moved from `PaymentController`).
  - `BalanceCommandListener`: `@KafkaListener(topics = Topics.PAYMENT_COMMANDS, groupId = "balance")`; handles Reserve/Capture/Release; any other type is logged at debug and skipped.
  - `PaymentCommandListener`: `groupId = "payment-validation"`; handles `ValidateBarcode`; other types skipped at debug.
- Consumes: `EventPublisher`.

- [ ] **Step 1: Write the failing test** `BalanceCommandListenerIT.ignoresValidationCommands`: publish a `ValidateBarcode` for a fresh saga through `EventPublisher` and the dispatcher; await the validation outcome for that saga on `payment.events` (`BarcodeValidated`); assert no `reservation` row exists for that saga and no DLQ record has its key. Also `reservesExactlyOnceAcrossGroups`: for a fresh `newAccount(100_000)` saga driven to `RESERVED_BALANCE`, assert exactly one `reservation` row and balance debited exactly once.
- [ ] **Step 2: Run** it. Expected: FAIL to compile (`BalanceCommandListener` missing).
- [ ] **Step 3:** Implement the moves and listeners above.
- [ ] **Step 4: Run** `./mvnw -q verify`. Expected: BUILD SUCCESS; all prior tests green with assertions unchanged.
- [ ] **Step 5: Commit** — `refactor: balance context with its own consumer group`.

### Task 5: Payment context (domain, use cases, ports, adapters)

**Files:**
- Move: `boleto/{ParsedBoleto,BoletoType,BoletoReason,InvalidBoletoException,CheckDigits,DueDates,BoletoParser}` → `payment/domain/boleto/` (`BoletoParser` loses `@Component`; bean declared in `payment/infrastructure/PaymentConfig`); `saga/{Saga,SagaState,Trigger,Transition,TransitionTable,Effect}` → `payment/domain/saga/`; `saga/SagaRepository`, `saga/IdempotencyRepository` → interfaces in `payment/domain/saga/` + `payment/infrastructure/persistence/Jdbc*` (the nested `TransitionRecord` and `IdempotencyRecord` records stay on the interfaces); `saga/SagaOrchestrator` → `payment/application/`; `reconciliation/ReconciliationJob` → `payment/application/ReconcileSettlements` (logic) + `payment/infrastructure/scheduling/ReconciliationScheduler` (`@Scheduled` wrapper); `participant/ValidationParticipant` → `payment/application/ValidateBarcode`; `participant/PaymentCommandListener` → `payment/infrastructure/messaging/ValidationCommandListener`; `saga/PaymentEventListener` → `payment/infrastructure/messaging/`; `boleto/BoletoController`, `boleto/InquiryResponse`, `payment/*` DTOs and controller, `api/*` → `payment/infrastructure/web/`; `boleto/BeneficiarioRegistry` → `payment/application/port/`; `boleto/MockBeneficiarioRegistry` → `payment/infrastructure/adapter/`; `saga/SagaProperties`, `reconciliation/ReconciliationProperties` → `payment/infrastructure/scheduling/`.
- Create: `payment/application/{StartPayment,InquireBoleto,GetPaymentStatus,PaymentRejection,PaymentRejectedException}`, `payment/application/port/{AccountDirectory,ReservationStatusQuery,SettlementStatusGateway}`, `payment/infrastructure/adapter/{InProcessAccountDirectory,InProcessReservationStatusQuery,InProcessSettlementStatusGateway}`, `payment/infrastructure/PaymentConfig`
- Test: `payment/infrastructure/web/PaymentRejectionMappingTest.java`, `payment/application/StartPaymentIT.java`; move existing payment/saga/boleto/reconciliation tests into matching packages.

**Interfaces:**
- Consumes: `EventPublisher` (Task 2), `BalanceQueries` (Task 4), `SettlementQueries` (Task 3), all only from `payment.infrastructure.adapter`.
- Produces:
  - `interface AccountDirectory { boolean exists(String accountId); }`
  - `interface ReservationStatusQuery { Optional<String> statusOf(UUID sagaId); }`
  - `interface SettlementStatusGateway { SettlementStatus query(String key); CancelOutcome cancel(String key); }` with payment-owned `enum SettlementStatus { SETTLED, REJECTED, IN_FLIGHT, NEVER_SEEN }`, `enum CancelOutcome { CANCELLED, ALREADY_SETTLED, ALREADY_REJECTED, IN_FLIGHT }`, and `SettlementUnreachableException` (unchecked), all in `payment/application/port/`. `InProcessSettlementStatusGateway` maps settlement's enums by name and `SettlementUnavailableException` → `SettlementUnreachableException`.
  - `enum PaymentRejection { IDEMPOTENCY_KEY_REUSED, AMOUNT_NOT_MONETARY, ZERO_AMOUNT, UNKNOWN_ACCOUNT, WORKFLOW_NOT_FOUND }`; `PaymentRejectedException(PaymentRejection reason)`.
  - `record StartPaymentCommand(String idempotencyKey, String code, String payerAccountId)`; `record StartResult(UUID workflowId, boolean created, String state)`; `StartPayment.start(StartPaymentCommand) : StartResult` runs, in order: parse (throws `InvalidBoletoException`), monetary check, zero check, `AccountDirectory.exists`, then `SagaOrchestrator.start(idempotencyKey, payerAccountId, ParsedBoleto)` (`@Transactional`, called on the orchestrator bean, not on `this`), then on replay reads the current state. Messages, hash input (`barcode + "|" + payerAccountId`) and saga row identical to today.
  - `InquireBoleto.inquire(String raw) : Inquiry` where `record Inquiry(ParsedBoleto boleto, BeneficiarioRegistry.Beneficiario beneficiario)`; web builds `InquiryResponse` from it.
  - `GetPaymentStatus.status(UUID workflowId) : PaymentStatus` where `record PaymentStatus(Saga saga, String reservation, List<SagaRepository.TransitionRecord> history)`; throws `PaymentRejectedException(WORKFLOW_NOT_FOUND)`. Workflow-id parsing (400 `INVALID_WORKFLOW_ID`) and the missing-header check (400 `MISSING_IDEMPOTENCY_KEY`) stay in the web layer.
  - `ReconcileSettlements.runOnce() : int`: same logic and return value as `ReconciliationJob.runOnce()`; tests call it under its new name.
  - Web mapping (`ApiExceptionHandler`): `IDEMPOTENCY_KEY_REUSED` → 409; `AMOUNT_NOT_MONETARY`, `ZERO_AMOUNT`, `UNKNOWN_ACCOUNT` → 422; `WORKFLOW_NOT_FOUND` → 404; each with the `ApiError` of the same name.

- [ ] **Step 1: Write the failing tests**
  - `PaymentRejectionMappingTest.everyRejectionMapsToTheOriginalStatusAndReason`: for every `PaymentRejection` value, the handler returns the status above and `reason` equal to the value's name; the test fails if a new enum value has no mapping (iterate `PaymentRejection.values()`).
  - `StartPaymentIT.sagaAndOutboxCommitTogether`: make `EventPublisher.append` fail for one saga (a runtime toggle on a test-support decorator registered in `TestClockConfig`, in the style of `FaultInjectingSettlementProvider`), call `StartPayment.start` for a fresh key and account, expect the exception, then assert no `saga` row, no `idempotency_key` row and no outbox row for that key; clear the toggle, retry the same key, assert 1 saga, 1 `ValidateBarcode` outbox row.
- [ ] **Step 2: Run** them. Expected: FAIL to compile.
- [ ] **Step 3:** Implement the moves, use cases, ports and adapters above; web layer maps `PaymentRejectedException`; `SagaOrchestrator` no longer imports `api`, `payment.infrastructure` or `org.springframework.http`.
- [ ] **Step 4: Run** `./mvnw -q verify`. Expected: BUILD SUCCESS; every pre-existing test green with assertions unchanged; `ArchitectureTest` green.
- [ ] **Step 5: Commit** — `refactor: payment context with use cases and caller-owned ports`.

### Task 6: Make the rules strict and show the payoff

**Files:**
- Modify: `src/test/java/com/boletopay/ArchitectureTest.java`
- Create: `src/test/java/com/boletopay/payment/application/StartPaymentTest.java`

**Interfaces:**
- Consumes: `StartPayment`, its ports, `SagaOrchestrator` (Task 5).

- [ ] **Step 1: Tighten `ArchitectureTest`:** remove `allowEmptyShould(true)` from every rule; add `legacyPackagesAreEmpty`: no classes reside in `com.boletopay.(api|boleto|common|config|ledger|messaging|outbox|participant|reconciliation|saga|settlement.mock)..` nor directly in `com.boletopay.payment`, `com.boletopay.settlement`, `com.boletopay.balance` outside the three layer packages.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=ArchitectureTest`. Expected: PASS (if FAIL, the named leftover class moves to its layer; rules are not weakened).
- [ ] **Step 3: Write `StartPaymentTest`** (plain JUnit, no Spring): in-memory fakes for `AccountDirectory`, `SagaRepository`, `IdempotencyRepository`, `EventPublisher`; real `BoletoParser` with a fixed `Clock`. Tests:
  - `unknownAccountIsRejectedBeforeAnySagaExists`: `DemoBoletos.HAPPY_150_00` with an account the fake doesn't know → `PaymentRejectedException` with `UNKNOWN_ACCOUNT`; fake repositories empty; no event appended.
  - `replayWithSameBodyReturnsOriginalWorkflow`: two starts with the same key and body → same `workflowId`, second `created == false`, one `ValidateBarcode` appended.
  - `reuseWithDifferentBodyIsRejected`: same key, different payer → `IDEMPOTENCY_KEY_REUSED`.
  - `referenceQuantityBoletoIsRejected`: an arrecadação code with position 3 = `7` (reuse the factory the existing parser tests use) → `AMOUNT_NOT_MONETARY`.
- [ ] **Step 4: Run** `./mvnw -q test -Dtest=StartPaymentTest`. Expected: PASS (these characterise existing behaviour; if one fails, the refactor changed behaviour: fix the code, not the test).
- [ ] **Step 5: Commit** — `test: strict architecture rules and Spring-free use-case tests`.

### Task 7: README and final verification

**Files:**
- Modify: `README.md` (Architecture and Testing sections), `src/test/java/com/boletopay/ReadmeTest.java` only if a new required phrase is asserted.

- [ ] **Step 1:** In Architecture, add: the three contexts with the data each owns (table); a package-map figure of one context (code block, not Mermaid); the paragraph "deployed as one artifact today; each context becomes a service by swapping the in-process adapters in `infrastructure/adapter` for HTTP clients, giving balance its own database and each service its own outbox"; the consumer-group change and that a `balance.commands` topic is the cleaner end state after a split (not built). Update any class name inside a Mermaid block that moved, nothing else in it. In Testing, add `ArchitectureTest` and `StartPaymentTest` to the map.
- [ ] **Step 2: Run** `./mvnw -q test -Dtest=ReadmeTest` and the Mermaid parse check (jsdom + `mermaid@11` `parse()` in a scratch dir under the plan workspace, deleted afterwards). Expected: PASS, 9/9 OK.
- [ ] **Step 3: Run** `./mvnw verify`. Expected: BUILD SUCCESS.
- [ ] **Step 4: Cold start:** `docker compose down -v --remove-orphans; docker image rm processo-itau-app 2>/dev/null || true; docker compose up --build -d; timeout 180 sh -c 'until docker compose ps app | grep -q healthy; do sleep 3; done'; ./smoke.sh; docker compose down -v`. Expected: `SMOKE OK`, exit 0.
- [ ] **Step 5: Commit** — `docs: explain the context map and the path to separate services`.
