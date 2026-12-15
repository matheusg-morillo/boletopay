# Ports and Adapters Layout Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Restructure every context into `domain` / `application/port/{in,out}` / `application/service` / `adapter/{in,out}` / `config`, with use-case interfaces as inbound ports, enforced by `ArchitectureTest`.

**Architecture:** Pure package moves plus one interface extracted per use-case class. One context per task, in dependency order (shared, settlement, balance, payment), so each commit compiles and passes `./mvnw verify`. `ArchitectureTest` gains the new rules for each context as it migrates; the legacy rules go in the last task.

**Tech Stack:** Java 21, Spring Boot 3.3, Maven, ArchUnit 1.5, Testcontainers.

**Spec:** `docs/superpowers/specs/2026-12-15-ports-and-adapters-layout-design.md`

## Global Constraints

- No behaviour change. No test assertion changes; tests change only package, imports, the type they inject (`XxxUseCase`), and the class they construct (`XxxService`).
- Inbound port: `XxxUseCase` interface in `<ctx>.application.port.in`, where `Xxx` is the current class name. Implementation: `XxxService` in `<ctx>.application.service`.
- Records nested in a use-case class (`StartPayment.Result`, `GetPaymentStatus.PaymentStatus`, `InquireBoleto.Inquiry`, `SagaOrchestrator.StartResult`) move onto the interface (`StartPaymentUseCase.Result`, ...).
- `@Service`, `@Transactional` and constructors stay on the `Service` class. Beans built in `PaymentConfig` stay built there.
- Every commit must pass `LC_ALL=C ./mvnw -q verify` (needs Docker).
- Use `git mv` for moves so history follows the files. Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

- Spring proxies: a `@Transactional` service injected by interface must still run inside a transaction. Covered by the existing ITs (`SagaOrchestratorIT`, `BalanceIT`); they must not be skipped.
- Bean ambiguity: two beans implementing one `UseCase` interface (e.g. a test fake plus the service). Covered by `ApplicationContextIT`.
- `@ConfigurationPropertiesScan` on `BoletoPayApplication` must still find the moved `*Properties` classes. Covered by `ApplicationContextIT`.
- Cross-context types: payment's `adapter/out/settlement` catches `settlement.domain.SettlementUnavailableException`, and balance/settlement query results are domain types. The cross-context rule therefore allows the other context's `application.port.in..` **and** `domain..`. This is a deliberate reading of the spec; flag it in the final report.
- Controllers read `port.out` record types through use-case results (`SagaRepository.TransitionRecord`, `BeneficiarioRegistry.Beneficiario`). The `adapter.in` rule therefore forbids `application.service..` and `adapter.out..`, not all of `port.out`. Flag it in the final report.

---

## Shared mechanics (every context task)

For each row of a task's move table:

1. `git mv` the file to the new directory and fix its `package` line.
2. Replace the old fully-qualified name everywhere under `src/`:
   `grep -rl 'old.pkg.Name\b' src | xargs sed -i 's/old\.pkg\.Name\b/new.pkg.Name/g'`
3. Classes that referenced a moved class by simple name from the **same old package** now need an import; the compiler lists them.

Tests move to the package mirroring the class they test (`src/test/java/...`), same mechanics.

## ArchitectureTest scaffolding (introduced in Task 1, extended in Tasks 2-4)

Add to `src/test/java/com/boletopay/ArchitectureTest.java`:

```java
/** Contexts already on the ports-and-adapters layout. Grows one entry per migration commit. */
private static final List<String> MIGRATED = List.of("shared");
```

and these `@ArchTest static void` rules, each looping over `MIGRATED` with `c = ROOT + ctx + "."`:

| Rule | Assertion |
|---|---|
| `domainIsPure` | `classes().that().resideInAPackage(c + "domain..").should().onlyDependOnClassesThat().resideInAnyPackage("java..", c + "domain..", ROOT + "shared.domain..")` |
| `applicationNeverSeesAdaptersOrConfig` | `noClasses().that().resideInAPackage(c + "application..").should().dependOnClassesThat().resideInAnyPackage(c + "adapter..", c + "config..", ROOT + "*.adapter..")` plus the existing `APPLICATION_FORBIDDEN` minus `"..infrastructure.."` |
| `inboundAdaptersUsePortsOnly` | `noClasses().that().resideInAPackage(c + "adapter.in..").should().dependOnClassesThat().resideInAnyPackage(c + "application.service..", c + "adapter.out..")` |
| `onlyConfigSeesServices` | `noClasses().that().resideOutsideOfPackages(c + "config..", c + "application.service..").should().dependOnClassesThat().resideInAPackage(c + "application.service..")` |
| `migratedContextsUseLayout` | `classes().that().resideInAPackage(c + "..").should().resideInAnyPackage(c + "domain..", c + "application.port.in..", c + "application.port.out..", c + "application.service..", c + "adapter.in..", c + "adapter.out..", c + "adapter.kafka..", c + "config..", c + "messaging..")` (the last two exist only in `shared`) |

Rules that may find no classes for a context (`adapter.in` in `shared`, services in `shared`) use `.allowEmptyShould(true)`. `migratedContextsUseLayout` is each task's red: it fails, listing the classes still in old packages, until the move table is applied. In every task, also add the context's new top-level packages (`<ctx>.application.port..`, `<ctx>.application.service..`, `<ctx>.adapter..`, `<ctx>.config..`) to `legacyPackagesAreEmpty`, so the old rule keeps passing.

---

### Task 1: shared context

**Files:** moves below; `ArchitectureTest.java`.

| From | To |
|---|---|
| `shared.application.EventPublisher` | `shared.application.port.out.EventPublisher` |
| `shared.infrastructure.ClockConfig` | `shared.config.ClockConfig` |
| `shared.infrastructure.kafka.{KafkaConfig,MessageCodec,UndecodableMessageException}` | `shared.adapter.kafka.*` |
| `shared.infrastructure.outbox.{OutboxDispatcher,OutboxWriter}` | `shared.adapter.out.outbox.*` |
| `shared.infrastructure.outbox.OutboxProperties` | `shared.config.OutboxProperties` |
| tests `shared/infrastructure/kafka/*`, `shared/infrastructure/outbox/*` | `shared/adapter/kafka/*`, `shared/adapter/out/outbox/*` |

`shared.domain` and `shared.messaging` stay.

**Interfaces:**
- Produces: `com.boletopay.shared.application.port.out.EventPublisher`, `com.boletopay.shared.adapter.kafka.MessageCodec`, the `MIGRATED` list and four rules above.

- [ ] **Step 1:** Add `MIGRATED = List.of("shared")` and the four rules to `ArchitectureTest`.
- [ ] **Step 2:** Run `LC_ALL=C ./mvnw -q test -Dtest=ArchitectureTest`. Expected: FAIL on `migratedContextsUseLayout`, listing `EventPublisher`, `ClockConfig` and the `kafka`/`outbox` classes.
- [ ] **Step 3:** Apply the move table.
- [ ] **Step 4:** Run `LC_ALL=C ./mvnw -q verify`. Expected: BUILD SUCCESS.
- [ ] **Step 5:** Commit `shared: move to ports and adapters layout`.

### Task 2: settlement context

**Files:** moves below; new `SettlePaymentUseCase.java`, `SettlementQueriesUseCase.java`; `ArchitectureTest.java`.

| From | To |
|---|---|
| `settlement.application.port.{SettlementProvider,CallProtection}` | `settlement.application.port.out.*` |
| `settlement.application.SettlePayment` | `settlement.application.service.SettlePaymentService` |
| `settlement.application.SettlementQueries` | `settlement.application.service.SettlementQueriesService` |
| `settlement.infrastructure.SettlementCommandListener` | `settlement.adapter.in.messaging.SettlementCommandListener` |
| `settlement.infrastructure.{HttpSettlementProvider,SettlementResilience}` | `settlement.adapter.out.http.*` |
| `settlement.infrastructure.SettlementProperties` | `settlement.config.SettlementProperties` |
| test `settlement/application/SettlePaymentTest` | `settlement/application/service/SettlePaymentServiceTest` |
| test `settlement/infrastructure/SettlementResilienceTest` | `settlement/adapter/out/http/SettlementResilienceTest` |

**Interfaces:**
- Produces, in `com.boletopay.settlement.application.port.in`:
  - `interface SettlePaymentUseCase { void settle(SagaMessage.SettlePayment cmd); }`
  - `interface SettlementQueriesUseCase { QueryResult query(String key); CancelResult cancel(String key); }`
- Payment's `InProcessSettlementStatusGateway` switches to `SettlementQueriesUseCase` in this task (it is still in `payment.infrastructure.adapter`).

- [ ] **Step 1:** Add `"settlement"` to `MIGRATED` and its packages to `legacyPackagesAreEmpty`.
- [ ] **Step 2:** Run `LC_ALL=C ./mvnw -q test -Dtest=ArchitectureTest`. Expected: FAIL on `migratedContextsUseLayout`, listing the `settlement.application` and `settlement.infrastructure` classes.
- [ ] **Step 3:** Create the two `UseCase` interfaces, apply the move table, make each `Service` `implements` its interface, and change `SettlementCommandListener` and `InProcessSettlementStatusGateway` to depend on the interface.
- [ ] **Step 4:** Run `LC_ALL=C ./mvnw -q verify`. Expected: BUILD SUCCESS.
- [ ] **Step 5:** Commit `settlement: move to ports and adapters layout`.

### Task 3: balance context

**Files:** moves below; four new `UseCase` interfaces; `ArchitectureTest.java`.

| From | To |
|---|---|
| `balance.domain.{AccountRepository,ReservationRepository}` | `balance.application.port.out.*` |
| `balance.application.{ReserveBalance,ReleaseReservation,CaptureReservation,BalanceQueries}` | `balance.application.service.XxxService` |
| `balance.infrastructure.messaging.BalanceCommandListener` | `balance.adapter.in.messaging.BalanceCommandListener` |
| `balance.infrastructure.persistence.*` | `balance.adapter.out.persistence.*` |
| test `balance/application/BalanceIT` | `balance/application/service/BalanceIT` |
| test `balance/infrastructure/messaging/BalanceCommandListenerIT` | `balance/adapter/in/messaging/BalanceCommandListenerIT` |

`Reservation`, `ReservationStatus` stay in `balance.domain`.

**Interfaces:**
- Produces, in `com.boletopay.balance.application.port.in`:
  - `ReserveBalanceUseCase { void reserve(SagaMessage.ReserveBalance cmd); }`
  - `ReleaseReservationUseCase { void release(SagaMessage.ReleaseReservation cmd); }`
  - `CaptureReservationUseCase { void capture(SagaMessage.CaptureReservation cmd); }`
  - `BalanceQueriesUseCase { boolean accountExists(String accountId); Optional<String> visibleReservationStatus(UUID sagaId); }`
- Payment's `InProcessAccountDirectory` and `InProcessReservationStatusQuery` switch to `BalanceQueriesUseCase` in this task.

- [ ] **Step 1:** Add `"balance"` to `MIGRATED` and its packages to `legacyPackagesAreEmpty`.
- [ ] **Step 2:** Run `ArchitectureTest`. Expected: FAIL on `migratedContextsUseLayout`, listing the balance use cases, both repository interfaces and the `infrastructure` classes.
- [ ] **Step 3:** Create the interfaces, apply the move table, wire listener, ITs and payment's in-process adapters to the interfaces.
- [ ] **Step 4:** Run `LC_ALL=C ./mvnw -q verify`. Expected: BUILD SUCCESS.
- [ ] **Step 5:** Commit `balance: move to ports and adapters layout`.

### Task 4: payment context

**Files:** moves below; six new `UseCase` interfaces; `ArchitectureTest.java`.

| From | To |
|---|---|
| `payment.domain.saga.{SagaRepository,IdempotencyRepository}` | `payment.application.port.out.*` |
| `payment.application.port.*` (`AccountDirectory`, `ReservationStatusQuery`, `SettlementStatusGateway`, `SettlementStatus`, `CancelOutcome`, `SettlementUnreachableException`, `BeneficiarioRegistry`) | `payment.application.port.out.*` |
| `payment.application.{StartPaymentCommand,PaymentRejectedException,PaymentRejection}` | `payment.application.port.in.*` |
| `payment.application.{StartPayment,InquireBoleto,GetPaymentStatus,ValidateBarcode,SagaOrchestrator,ReconcileSettlements}` | `payment.application.service.XxxService` |
| `payment.infrastructure.web.*` | `payment.adapter.in.web.*` |
| `payment.infrastructure.messaging.*` | `payment.adapter.in.messaging.*` |
| `payment.infrastructure.scheduling.ReconciliationScheduler` | `payment.adapter.in.scheduling.ReconciliationScheduler` |
| `payment.infrastructure.scheduling.{ReconciliationProperties,SagaProperties}`, `payment.infrastructure.PaymentConfig` | `payment.config.*` |
| `payment.infrastructure.persistence.*` | `payment.adapter.out.persistence.*` |
| `payment.infrastructure.adapter.{InProcessAccountDirectory,InProcessReservationStatusQuery}` | `payment.adapter.out.balance.*` |
| `payment.infrastructure.adapter.InProcessSettlementStatusGateway` | `payment.adapter.out.settlement.*` |
| `payment.infrastructure.adapter.MockBeneficiarioRegistry` | `payment.adapter.out.beneficiario.*` |
| tests `payment/application/*` | `payment/application/service/*` (`StartPaymentTest` → `StartPaymentServiceTest`) |
| tests `payment/infrastructure/web/*`, `.../scheduling/*` | `payment/adapter/in/web/*`, `payment/adapter/in/scheduling/*` |

**Interfaces:**
- Produces, in `com.boletopay.payment.application.port.in`:
  - `StartPaymentUseCase { record Result(UUID workflowId, boolean created, String state) {} Result start(StartPaymentCommand command); }`
  - `InquireBoletoUseCase { record Inquiry(ParsedBoleto boleto, BeneficiarioRegistry.Beneficiario beneficiario) {} Inquiry inquire(String raw); }`
  - `GetPaymentStatusUseCase { record PaymentStatus(Saga saga, String reservation, List<SagaRepository.TransitionRecord> history) {} PaymentStatus status(UUID workflowId); }`
  - `ValidateBarcodeUseCase { void validate(SagaMessage.ValidateBarcode cmd); }`
  - `SagaOrchestratorUseCase { record StartResult(UUID workflowId, boolean created) {} StartResult start(String idempotencyKey, String payerAccountId, ParsedBoleto boleto); void apply(UUID sagaId, Trigger trigger); void handle(SagaMessage event); void recordInconclusive(UUID sagaId); }`
  - `ReconcileSettlementsUseCase { int runOnce(); }` (`Settings` record stays on `ReconcileSettlementsService`; only `PaymentConfig` builds it).
- `StartPaymentService` and `ReconcileSettlementsService` depend on `SagaOrchestratorUseCase`, not the service.

- [ ] **Step 1:** Add `"payment"` to `MIGRATED` and its packages to `legacyPackagesAreEmpty`.
- [ ] **Step 2:** Run `ArchitectureTest`. Expected: FAIL on `migratedContextsUseLayout`, listing the payment `application` and `infrastructure` classes and the two saga repositories.
- [ ] **Step 3:** Create the interfaces, apply the move table, switch controllers, listeners, the scheduler, ITs and `StartPaymentIT`/`SagaOrchestratorIT` injections to the `UseCase` types; `StartPaymentServiceTest` constructs `StartPaymentService`.
- [ ] **Step 4:** Run `LC_ALL=C ./mvnw -q verify`. Expected: BUILD SUCCESS.
- [ ] **Step 5:** Commit `payment: move to ports and adapters layout`.

### Task 5: final architecture rules and README

**Files:** `ArchitectureTest.java`, `README.md`.

- [ ] **Step 1:** Replace `MIGRATED` with the full list and delete `contextsOnlyMeetThroughAdapters` and `legacyPackagesAreEmpty`. Add:
  - `contextsMeetOnlyThroughPorts`: for each `x != y` in `payment, balance, settlement`:
    `noClasses().that().resideInAPackage(ROOT + x + "..").and().resideOutsideOfPackage(ROOT + x + ".adapter.out..").should().dependOnClassesThat().resideInAPackage(ROOT + y + "..")`, and
    `noClasses().that().resideInAPackage(ROOT + x + ".adapter.out..").should().dependOnClassesThat(resideInAPackage(ROOT + y + "..").and(resideOutsideOfPackages(ROOT + y + ".application.port.in..", ROOT + y + ".domain..")))`.
  - `layoutIsPortsAndAdapters`: every class resides in `com.boletopay`, `mockprovider..`, `shared.messaging..`, `shared.adapter.kafka..`, or for each context `<ctx>.domain..`, `<ctx>.application.port.in..`, `<ctx>.application.port.out..`, `<ctx>.application.service..`, `<ctx>.adapter.in..`, `<ctx>.adapter.out..`, `<ctx>.config..` (contexts: `payment, balance, settlement, shared`).
  - Keep `nobodyUsesTheMockProvider` and `noCyclesBetweenContexts`; drop the now-redundant `domainIsFrameworkFree`/`applicationHasNoAdapterTech` only if the per-context rules cover them (they do for `domain`; keep `applicationHasNoAdapterTech` with `"..infrastructure.."` replaced by `"..adapter.."`).
- [ ] **Step 2:** Mutation check: temporarily make `PaymentController` inject `StartPaymentService`; run `ArchitectureTest`; expected FAIL on `inboundAdaptersUsePortsOnly`. Revert.
- [ ] **Step 3:** Mutation check: temporarily make `payment.adapter.out.balance.InProcessAccountDirectory` inject `BalanceQueriesService`; expected FAIL on `contextsMeetOnlyThroughPorts`. Revert.
- [ ] **Step 4:** Update `README.md` section 4: the bounded-contexts paragraph (layers are `domain`, `application` with `port/in`, `port/out`, `service`, `adapter/in`, `adapter/out`, `config`), the package map, the cross-context paragraph (payment's `adapter/out` calls balance's and settlement's `port/in`), and the `ArchitectureTest` row in the test table. `ReadmeTest` must still pass (9 mermaid blocks, demo codes).
- [ ] **Step 5:** Run `LC_ALL=C ./mvnw -q verify`. Expected: BUILD SUCCESS.
- [ ] **Step 6:** Commit `test: enforce the ports and adapters layout`.
