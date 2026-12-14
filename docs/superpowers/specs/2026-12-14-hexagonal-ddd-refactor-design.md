# Hexagonal / DDD Refactor: Design

**Date:** 2026-12-14
**Status:** Draft for approval
**Builds on:** `2025-12-12-boleto-payment-saga-design.md` (behaviour stays as that spec defines it)

---

## 1. Intent

Restructure the boleto payment saga so the code reads as three bounded
contexts, each organised as a hexagon: a framework-free domain, an
application layer of use cases and ports, and an infrastructure layer of
adapters.

Why:

- The code should be shaped so each context could later be split into its own
  service with its own database, without touching domain or use-case code.
  Splitting means replacing in-process adapters with network adapters.
- The layout should be the DDD layout the author is used to
  (`domain`, `application`, `infrastructure` per context), so the code is easy
  to navigate during the interview.

## 2. Goals, non-goals, anti-goals

**Goals**

- Three bounded contexts: `payment`, `balance`, `settlement`.
- Each context has exactly three layers: `domain`, `application`,
  `infrastructure`.
- `domain` is plain Java: no Spring, JDBC, Kafka, Jackson, Jakarta,
  Resilience4j or Swagger imports.
- Contexts depend on each other only through (a) the shared message contracts
  and (b) synchronous ports declared by the caller and implemented by an
  in-process adapter.
- The rules are enforced by ArchUnit tests, not by convention.
- The README's architecture section explains the package map and the
  "single deployable today, three services tomorrow" story.

**Non-goals**

- Actually splitting into separate deployables, databases or Maven modules.
- New features, new endpoints or new business rules.
- Changing the saga state machine, timings, retry or circuit-breaker settings.

**Anti-goals (failure even if it compiles)**

- Any observable behaviour change: HTTP paths, request/response bodies, status
  codes, reason codes, Kafka message payloads, database schema, timings, smoke
  output. The existing test suite and `./smoke.sh` are the oracle; they must
  pass with assertions unchanged (only imports, package names and wiring in
  tests may change, except where section 6.3 says otherwise).
- Ceremony that hides the flow: mapper classes between identical shapes,
  interfaces with a single trivial pass-through and no boundary reason,
  "manager"/"helper" classes.
- Eventual consistency between payment and balance (the author chose
  synchronous calls).

## 3. Constraints

All Global Constraints of the original plan still hold: Java 21, Spring Boot
3.3.x, JdbcTemplate with explicit SQL (no JPA), time only from the injected
`Clock`, one Spring test context for all ITs, Awaitility instead of sleeps,
barcodes logged only masked, Kafka only through the outbox (DLQ excepted), only
the orchestrator writes `saga`/`saga_transition`.

Existing Flyway migrations are immutable; this refactor adds no migration.

## 4. Approaches considered

| | Approach | Trade-off | Decision |
|---|---|---|---|
| A | Pure domain; `application` uses Spring's `@Transactional`; ArchUnit enforces layers | `application` depends on one Spring annotation; easiest to read | **Chosen by the author** |
| B | Framework-free `application` too, with a `UnitOfWork` port | Stricter, more boilerplate per use case, reads as ceremony | Rejected |
| C | One Maven module per context | Compiler-enforced, but heavy restructure of poms, test context and Docker build for what ArchUnit already gives | Rejected |

Cross-context reads (payment asking balance):

| | Approach | Trade-off | Decision |
|---|---|---|---|
| 1 | Caller-owned port, in-process adapter today, HTTP adapter after a split | Always current data; synchronous dependency on balance | **Chosen by the author** |
| 2 | Payment keeps a local copy fed by balance events | No sync dependency; eventually consistent (`UNKNOWN_ACCOUNT` right after account creation, stale reservation status), new events and tables | Rejected |

Boleto is not its own context: the author decided boleto parsing, validation
and inquiry belong to the `payment` service.

## 5. Bounded contexts

| Context | Responsibility | Data it owns | Inbound | Outbound |
|---|---|---|---|---|
| `payment` | Boleto parsing/validation/inquiry, payment and status endpoints, idempotency, saga orchestration, reconciliation | `saga`, `saga_transition`, `idempotency_key` | REST (`/api/v1/boletos`, `/api/v1/payments`), Kafka (`payment.commands` validation, `payment.events`), scheduler (reconciliation) | Outbox, `AccountDirectory` and `ReservationStatusQuery` (to balance), `SettlementStatusGateway` (to settlement), `BeneficiarioRegistry` |
| `balance` | Reserve, capture, release, decline payer funds | `account`, `reservation` | Kafka (balance commands), in-process queries (`BalanceQueries`) | Outbox |
| `settlement` | Call the external provider with retry and circuit breaker; report outcomes; answer query/cancel for reconciliation | none | Kafka (`settlement.commands`), in-process (`SettlementQueries`) | `SettlementProvider` port (HTTP) , outbox |

The mock settlement provider (`MockSettlementController`, `MockSettlementStore`,
`mock_settlement` tables) is not part of any context. It stands in for an
external bank system and moves to `com.boletopay.mockprovider`.

## 6. Package layout

```
com.boletopay
├── BoletoPayApplication
├── shared
│   ├── domain          Masking
│   ├── application     EventPublisher (port: append a SagaMessage in the caller's transaction)
│   ├── messaging       SagaMessage, Topics            (published language: the contracts all contexts share)
│   └── infrastructure  outbox (OutboxWriter implements EventPublisher, OutboxDispatcher, OutboxProperties),
│                       kafka (KafkaConfig, MessageCodec, UndecodableMessageException), ClockConfig
├── payment
│   ├── domain
│   │   ├── boleto      ParsedBoleto, BoletoType, BoletoReason, InvalidBoletoException, CheckDigits, DueDates, BoletoParser
│   │   └── saga        Saga, SagaState, Trigger, Transition, TransitionTable, Effect,
│   │                   SagaRepository, IdempotencyRepository (interfaces), domain exceptions
│   ├── application
│   │   ├── port        AccountDirectory, ReservationStatusQuery, SettlementStatusGateway, BeneficiarioRegistry
│   │   └──             StartPayment, InquireBoleto, GetPaymentStatus, ValidateBarcode,
│   │                   SagaOrchestrator (apply / handle / recordInconclusive), ReconcileSettlements
│   └── infrastructure
│       ├── web         BoletoController, PaymentController, request/response DTOs, ApiError, ApiException, ApiExceptionHandler
│       ├── messaging   PaymentEventListener, ValidationCommandListener
│       ├── persistence JdbcSagaRepository, JdbcIdempotencyRepository
│       ├── scheduling  ReconciliationScheduler, ReconciliationProperties, SagaProperties
│       └── adapter     InProcessAccountDirectory, InProcessReservationStatusQuery,
│                       InProcessSettlementStatusGateway, MockBeneficiarioRegistry
├── balance
│   ├── domain          Account, Reservation, ReservationStatus (HELD/CAPTURED/RELEASED/DECLINED),
│   │                   AccountRepository, ReservationRepository (interfaces)
│   ├── application     ReserveBalance, CaptureReservation, ReleaseReservation, BalanceQueries
│   └── infrastructure  messaging (BalanceCommandListener), persistence (JdbcAccountRepository, JdbcReservationRepository)
├── settlement
│   ├── domain          SettleResult, QueryResult, CancelResult, SettlementUnavailableException
│   ├── application     port/SettlementProvider, SettlePayment, SettlementQueries
│   └── infrastructure  HttpSettlementProvider, SettlementResilience, SettlementProperties, SettlementCommandListener
└── mockprovider        MockSettlementController, MockSettlementStore, MockSettlementProperties
```

Names above are the target. The builder may adjust a name when the code shows
a better fit, but not the layer a class sits in.

### 6.1 Layer rules

- **domain**: entities, value objects, the transition table, domain exceptions,
  repository interfaces. No framework imports. No `@Component`: domain objects
  that need wiring (e.g. `BoletoParser` needs a `Clock`) are constructed in an
  infrastructure `@Configuration`.
- **application**: one class per use case, plus ports for everything outside
  the context. May use `@Service`/`@Component` and `@Transactional` (and
  `TransactionOperations` where a use case must commit around a remote call, as
  `SettlePayment` does today). No JDBC, Kafka, HTTP, Jackson or Resilience4j
  imports. Throws domain or application exceptions, never HTTP types.
- **infrastructure**: adapters in (controllers, Kafka listeners, scheduler) and
  out (JDBC repositories, outbox, HTTP client, in-process cross-context
  adapters), configuration properties, Spring config. Maps application
  exceptions to HTTP status and `ApiError` reason codes.

### 6.2 Cross-context rules

- A context's `domain` and `application` never import another context.
- A context's `infrastructure` may import another context's `application`
  package only from an `adapter` class implementing one of its own ports
  (the in-process adapters). Nothing else crosses.
- Everyone may import `shared`.
- `mockprovider` is imported by nobody in `main` (the settlement HTTP adapter
  reaches it over HTTP).

Today's cross-context calls and where they go:

| Today | After |
|---|---|
| `PaymentController` → ledger `AccountRepository.exists` | `StartPayment` → `AccountDirectory` port → `InProcessAccountDirectory` → `balance.application.BalanceQueries` |
| `PaymentController` → ledger `ReservationRepository.findBySagaId` (DECLINED hidden) | `GetPaymentStatus` → `ReservationStatusQuery` port → adapter → `BalanceQueries`; the DECLINED → `null` rule moves into `BalanceQueries` or the adapter, unchanged in effect |
| `ReconciliationJob` → `SettlementClient.query/cancel` | `ReconcileSettlements` → `SettlementStatusGateway` port → `InProcessSettlementStatusGateway` → `settlement.application.SettlementQueries` → `SettlementProvider` |
| `SagaOrchestrator.start(PaymentRequest)` + `ApiException(CONFLICT)` | `StartPayment` takes an application command record; throws `IdempotencyKeyReusedException`; web maps it to 409 `IDEMPOTENCY_KEY_REUSED` |

### 6.3 Messaging

Kafka topics, message types and payloads are unchanged. One routing detail
must change: today a single `PaymentCommandListener` in group `participants`
consumes `payment.commands` and dispatches both validation commands (now
payment's) and balance commands (now balance's). Two listeners in the same
group would split partitions and each lose half the messages.

**Builder's call, recorded here:** give each context its own consumer group on
`payment.commands` (`payment-validation` and `balance`), and each listener
ignores message types it does not own. Topics stay identical, so the README
topology table only changes in its consumer-group column. A dedicated
`balance.commands` topic is the cleaner end state after a real split and is
noted in the README as such, not built.

### 6.4 Tests

- Tests move to the package of the class they test. Assertions stay unchanged.
- The one shared Spring test context, `IntegrationTest`, `MutableClock`,
  `FaultInjectingSettlementClient` (renamed to match `SettlementProvider`) and
  `DemoBoletos` stay in `support`.
- New `ArchitectureTest` (ArchUnit, `*Test`, runs under surefire) with one rule
  per bullet in 6.1 and 6.2, plus "no cycles between contexts".
- New plain unit tests where a use case can now be tested without Spring
  (at least `StartPayment` with in-memory fakes of its ports), to show the
  payoff of the hexagon.

## 7. README

Update section 4 (Architecture) and section 10 (Testing):

- a package-map figure for one context and the list of contexts with the data
  each owns;
- the "deployed as one artifact today; each context becomes a service by
  swapping the in-process adapters for HTTP clients, giving balance its own
  database and each service its own outbox" paragraph;
- the consumer-group change from 6.3;
- `ArchitectureTest` in the testing map.

Same writing rules as before: no em-dashes, Mermaid blocks untouched unless a
diagram names a class that moved (then update the name only and re-parse).

## 8. Order of work

Each step leaves `./mvnw verify` green and is its own commit:

1. Add ArchUnit and `ArchitectureTest` with the rules written but the
   not-yet-true ones disabled (or scoped), so each later step turns rules on.
2. `shared`: move messages, outbox, Kafka config, masking.
3. `settlement` context plus `mockprovider`.
4. `balance` context, the `BalanceQueries` service and consumer-group split.
5. `payment` context: domain (boleto, saga), application use cases and ports,
   infrastructure adapters; remove `PaymentController`'s direct repository use.
6. Enable every ArchUnit rule; add the use-case unit tests.
7. README; full verify plus cold start with `./smoke.sh`.

## 9. Left to the builder

- Exact class names within the layout, where the code suggests a better name.
- Whether `SagaOrchestrator` stays one application service or splits further
  (keep it one unless a split makes a use case clearer).
- How in-memory fakes for unit tests are written.
