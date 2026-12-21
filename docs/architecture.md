# Architecture

[Back to the README](../README.md)

Grey boxes are mocked. The settlement provider is a separate HTTP service (`mock-settlement`), the beneficiário registry is an in-process fake. Both sit behind real interfaces so the mocking is visible rather than assumed.

## Modules

The repository is a Maven multi-module build. Each service has its own `src/main/java/com/boletopay` tree, its own `pom.xml`, `application.yml` and Flyway scripts.

| Module | What |
|---|---|
| `shared` | Library, not deployed. Message contracts, the outbox, Kafka config (`boletopay-shared.yml`), `Masking`. |
| `payment` | Service on 8080. Public API, saga orchestration, settlement scheduler. |
| `balance` | Service on 8081. Reserve, capture and release funds. |
| `settlement` | Service on 8082. Calls the provider with retry and circuit breaker. |
| `mock-settlement` | Service on 8083. Fake external provider. No Kafka and no dependency on `shared`. |
| `all-in-one` | Assembles the four in one JVM and one database (`boletopay`). Not deployed. Owns the integration tests and `ArchitectureTest`. |

Build one service with `./mvnw -pl payment -am package`. Each service has its own database on the shared Postgres (`payment`, `balance`, `settlement`, `mocksettlement`) and its own outbox table, so no service reads another's data. Flyway scripts live in each module's `db/migration` and use version namespaces so they can merge in `all-in-one`: outbox `V1`, payment `V100`, balance `V200`, mock settlement `V400`.

## Bounded contexts

The code is split into three bounded contexts plus a shared kernel and a mock provider. Each context follows the ports and adapters layout under `com.boletopay`. `domain` holds rules with no framework types. `application` holds `port/in` (use case interfaces such as `StartPaymentUseCase`), `port/out` (what the core needs, such as `AccountDirectory`) and `service` (the use case implementations, such as `StartPaymentService`). `adapter/in` holds the web, messaging and scheduling entry points. `adapter/out` holds the JPA, JDBC, Kafka and HTTP implementations of the outbound ports. `config` holds the `@ConfigurationProperties` classes and wires the services that take configuration values.

| Context | Owns (data) | Owns (behaviour) |
|---|---|---|
| `payment` | `saga`, `saga_transition`, idempotency keys | Boleto parsing, validation and inquiry. Saga orchestration and payment status. Settlement follow-up: the scheduler that polls and reconciles (`ReconcileSettlements`). Payment never calls settlement. |
| `balance` | `account`, `reservation` | `ReserveBalance`, `CaptureReservation`, `ReleaseReservation`, `BalanceQueries`. |
| `settlement` | None. The provider holds the state. | `SettlePayment`, `QuerySettlement` and `CancelSettlement` commands, each one protected HTTP call (retry and circuit breaker) plus one outbox write. The `SettlementProvider` port. |
| `shared` | `outbox` (one table in each service's database) | Message contracts (`SagaMessage`, `Topics`), the outbox, Kafka config, `Masking`. |

`mockprovider` stands in for an external settlement bank and lives in the `mock-settlement` module. It belongs to no context, and nothing outside it depends on it. `HttpSettlementProvider` reaches it only over HTTP.

One context as a package map:

```text
com.boletopay.payment
├── domain
│   ├── boleto            BoletoParser, CheckDigits, ParsedBoleto
│   └── saga              Saga, SagaState, TransitionTable
├── application
│   ├── port
│   │   ├── in            StartPaymentUseCase, InquireBoletoUseCase,
│   │   │                 GetPaymentStatusUseCase, ValidateBarcodeUseCase,
│   │   │                 SagaOrchestratorUseCase, ReconcileSettlementsUseCase
│   │   └── out           SagaRepository, IdempotencyRepository, AccountDirectory,
│   │                     ReservationStatusQuery, BeneficiarioRegistry
│   └── service           StartPaymentService, InquireBoletoService,
│                         GetPaymentStatusService, ValidateBarcodeService,
│                         SagaOrchestratorService, ReconcileSettlementsService
├── adapter
│   ├── in
│   │   ├── web           PaymentController, BoletoController
│   │   ├── messaging     PaymentEventListener, ValidationCommandListener
│   │   └── scheduling    ReconciliationScheduler
│   └── out
│       ├── persistence   JpaSagaRepository, JpaIdempotencyRepository
│       ├── balance       HttpAccountDirectory,
│       │                 HttpReservationStatusQuery, BalanceHttpClient
│       └── beneficiario  MockBeneficiarioRegistry
└── config                PaymentConfig, SagaProperties, ReconciliationProperties
```

**Cross-context calls.** The `payment` application declares the ports it needs (`AccountDirectory`, `ReservationStatusQuery`). `HttpAccountDirectory` and `HttpReservationStatusQuery` in `payment/adapter/out/balance` implement them through `BalanceHttpClient`, which calls balance over HTTP:

| Call | Used for | Answers |
|---|---|---|
| `GET /internal/accounts/{id}` | Reject an unknown payer before a saga exists | `204` if the account exists, `404` if not |
| `GET /internal/reservations/{sagaId}` | The `reservation` field of the payment status | `200 {"status":"HELD"}` (or `CAPTURED`, `RELEASED`), `404` if there is none. A `DECLINED` reservation is also a `404`. |

Both endpoints are on `BalanceQueryController`, hidden from Swagger. The client uses a 500ms connect timeout and a 1s read timeout. Any answer outside the table (another 4xx, a 5xx, a body that does not decode) counts as balance unavailable. Payment reaches settlement only through commands on `settlement.commands` and sends balance commands only through `balance.commands`, with replies on `payment.events`. `ArchitectureTest` (in `all-in-one`, where every module is on one classpath) enforces that the contexts do not depend on each other's internals, and that an outbound adapter may use another context's `port/in` types and nothing else. Domain, application, inbound adapters and config never reference another context.

**With balance down.** `POST /api/v1/payments` answers `503` with `BALANCE_UNAVAILABLE` and stores nothing, so a retry with the same `Idempotency-Key` works once balance is back. `GET /api/v1/payments/status` answers `200` with `reservation: "UNKNOWN"`. A known limitation is that a replay of an already accepted `Idempotency-Key` also answers `503` while balance is down, because the account check runs before the idempotency lookup. While balance is stopped, Docker DNS answers NXDOMAIN for `balance`, and the JDK caches a failed lookup for 10s by default. Payment used to keep answering `503` for a few seconds after balance was healthy again. Every image now sets the security property `networkaddress.cache.negative.ttl=0` (a file passed with `-Djava.security.properties` in the `Dockerfile`), so payment resolves balance again on the next request. The `-Dsun.net.inetaddr.negative.ttl` system property does not work here, because `java.security` already sets the security property and that one wins.

**Consumer groups.** `payment.commands` carries only `ValidateBarcode`, read by group `payment-validation`. `balance.commands` carries the balance commands, read by group `balance`. Each topic has one consumer group, so a message that cannot be decoded is dead-lettered once.

**Runtime shape.** Each context is its own service with its own database and outbox. `all-in-one` keeps the in-process assembly for the integration tests: one JVM, one database, and the service URLs pinned to the same server (`payment.balance.base-url` and `settlement.base-url` point at `localhost`).

Compose uses healthchecks with `depends_on: service_healthy`, so each service starts only after the Kafka and Postgres it uses are ready (`mock-settlement` uses only Postgres). The five topics (`payment.commands`, `balance.commands`, `settlement.commands`, `payment.events`, `payment.dlq`, 3 partitions each) are created idempotently by the services at startup. Flyway creates each service's schema in its own database and seeds the accounts.

Each service module defaults to its own port (8080 to 8083) (`server.port: ${SERVER_PORT:...}`), so the four `*ServiceApplication` classes can run side by side from an IDE. In compose every container sets `SERVER_PORT=8080` and the host port maps to it.

Postgres is published on `localhost:5432` (user and password `boletopay`) and Kafka on `localhost:29092` (AKHQ, a UI for the topics and messages, on `localhost:8084`), in case you want to look inside while a saga runs. One Postgres instance holds four databases, `payment`, `balance`, `settlement` and `mocksettlement`, created by `docker/postgres/init.sql`.

Every service answers `/actuator/health` on its own port.

## C4 level 1: system context

```mermaid
C4Context
    title System Context: Boleto Payment Service

    Person(payer, "Payer / API client", "Inquires boletos and issues payments")

    System(bps, "Boleto Payment Service", "Validates boletos and executes payments through an orchestrated SAGA")

    System_Ext(settlement, "Settlement Service", "MOCKED, external settlement network")
    System_Ext(registry, "Beneficiário Registry", "MOCKED, bank registry (CIP/SPB)")

    Rel(payer, bps, "REST + JSON", "HTTPS")
    Rel(bps, settlement, "Settle (202), query, cancel by key", "HTTP")
    Rel(bps, registry, "Resolve beneficiário", "HTTP")

    UpdateElementStyle(settlement, $bgColor="grey")
    UpdateElementStyle(registry, $bgColor="grey")
```

## C4 level 2: containers

```mermaid
C4Container
    title Containers: Boleto Payment Service

    Person(payer, "API client")

    Container_Boundary(c, "Boleto Payment Service, three Spring Boot services") {
        Container(api, "REST API", "Spring Boot / springdoc", "3 endpoints + Swagger UI")
        Container(orch, "SAGA Orchestrator", "Kafka consumer + transition function", "SINGLE WRITER of saga state. No external I/O")
        Container(parts, "Validation + Balance Participants", "Kafka consumers + HTTP", "Validate barcode (payment), reserve / capture / release funds (balance). Balance also answers account and reservation queries")
        Container(sp, "Settlement Participant", "Kafka consumer + Resilience4j", "Settle, query and cancel by command, with retry and circuit breaker. No state")
        Container(recon, "Settlement Scheduler", "@Scheduled", "Claims sagas waiting on settlement, times out or queries. No HTTP calls")
        Container(outbox, "Outbox Dispatcher", "@Scheduled", "Publishes committed outbox rows to Kafka")
    }

    ContainerDb(pg, "PostgreSQL", "Postgres 16", "One database per service: saga state + history, idempotency keys, balances, reservations, each with its own outbox")
    ContainerQueue(kafka, "Kafka", "Kafka 3.7 KRaft", "payment.commands, balance.commands, settlement.commands, payment.events")
    Container_Ext(mock, "Mock Settlement", "Separate service", "MOCKED. accepts with 202, resolves later, query and cancel by key")

    Rel(payer, api, "REST", "HTTPS")
    Rel(api, orch, "start(payment)")
    Rel(orch, pg, "State + outbox row", "one transaction")
    Rel(parts, pg, "Business change + outbox row", "one transaction")
    Rel(sp, pg, "Outcome outbox row")
    Rel(outbox, pg, "Poll unpublished rows")
    Rel(outbox, kafka, "Publish")
    Rel(kafka, orch, "Events")
    Rel(kafka, parts, "Commands")
    Rel(kafka, sp, "SettlePayment, QuerySettlement, CancelSettlement")
    Rel(sp, mock, "POST / GET / cancel by key")
    Rel(recon, pg, "Claim due sagas (SKIP LOCKED)")
    Rel(recon, orch, "followUp(saga)")

    UpdateElementStyle(mock, $bgColor="grey")
```

**The single-writer property is the architectural claim.** Only the
Orchestrator mutates saga state. Participants do work and report; they never
transition. The REST API and the settlement scheduler call the orchestrator's
functions rather than writing state themselves. "Single writer" means a
single code path, not a single thread: the transition function locks the
saga row and checks the expected current state, so the Kafka consumer and
the scheduler can never interleave a transition.

## Kafka topology

| Topic | Produced by (via outbox) | Consumed by | Key |
|---|---|---|---|
| `payment.commands` | Orchestrator (`ValidateBarcode`) | Validation Participant (group `payment-validation`) | saga id |
| `balance.commands` | Orchestrator (`ReserveBalance`, `CaptureReservation`, `ReleaseReservation`) | Balance Participant (group `balance`) | saga id |
| `settlement.commands` | Orchestrator (`SettlePayment`, `QuerySettlement`, `CancelSettlement`) | Settlement Participant (group `settlement`) | saga id |
| `payment.events` | All participants | Orchestrator (group `orchestrator`) | saga id |
| `payment.dlq` | Consumer error handler | none (inspected by hand) | saga id |

Keying by saga id guarantees per-saga ordering within a partition while
allowing parallelism across sagas. Settlement has its own topic so a slow
settlement call cannot delay validation or balance commands. Each command
topic has a single consuming group, so a decode failure is dead-lettered
once.

Consumers commit their Kafka offset only **after** their database
transaction commits. A crash between the two redelivers the message, which
the idempotent consumers absorb (see [Idempotency](saga.md#idempotency)). A message that cannot be
decoded goes to `payment.dlq` at once. A transient database failure (Postgres
down, connection or transaction cannot be obtained, query timeout) is retried
in place with no time limit (500ms, x2, at most 10s apart), so the message is
processed once Postgres is back. Any other processing failure (a bug) is
retried the same way for 2 minutes and then goes to `payment.dlq`, and the
saga stays visibly in its current state.

## Not built

**Non-goals** (this is an interview exercise):

- Authentication, authorization, multi-tenancy.
- A real banking integration, or a real account system with double-entry accounting.
- A UI of any kind.
- Horizontal-scale tuning, partition-count optimisation, Kafka operations.
- Production-grade secret management. The compose file uses fixed local credentials.

**Production notes** (named, not built):

- **CDC outbox.** Debezium on the Postgres WAL with the Outbox Event Router replaces the polling dispatcher: WAL commit order, one publisher, no polling. It was left out because it adds a Kafka Connect JVM and a connector registration step to the cold start, and moves the retry story out of readable code.
- **Partitioned dispatchers.** One dispatcher, enforced by the advisory lock, is the current limit. Partitioning the outbox by saga id across dispatchers scales it without breaking per-saga ordering.
- **Idempotency-key expiry.** Keys are kept forever here. Production would expire them after a retention window.
- **Outbox retention.** Published rows are kept so the demo can show what was sent. Production would delete them after a retention window.
- **Real settlement and registry providers.** They have to meet the assumptions in [mocks.md](mocks.md#settlement-service), and the registry would need real failure handling.
