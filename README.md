# Boleto Payment Saga

## 1. What this is

A Java 21 / Spring Boot 3.3 backend that inquires Brazilian boletos and pays them through an orchestrated, event-driven saga over real Kafka, with Postgres as the single source of truth. It exposes three REST endpoints (inquiry, payment issuance, payment status), validates both boleto families (bank título and arrecadação) with their own check-digit rules, and writes every state change and the message it causes in one transaction (transactional outbox). The code is a Maven multi-module monorepo that runs as four containers (payment, balance, settlement and a mock settlement provider). The beneficiário registry, the payer balance and the settlement network are mocked, and section 6 draws the line between what is computed and what is mocked.

The design rests on one sentence:

> A settlement call that times out is **not** a settlement that failed.
> Treating it as failure causes premature compensation, which in a payments
> system means releasing money that was in fact already captured.

When settlement times out, the saga does not compensate. It stays in `SETTLEMENT_UNKNOWN`, keeps the funds held, and the orchestrator's scheduler asks settlement what happened to the payment key. Settlement itself is asynchronous: it answers `202 Accepted` to a request and the orchestrator polls for the outcome. Only a business rejection, or a successful `cancel` after the give-up deadline, releases the funds.

Contents: [Run it](#2-run-it), [Demo boletos](#3-demo-boletos), [Architecture](#4-architecture), [The saga](#5-the-saga), [Computed vs mocked](#6-computed-vs-mocked), [Mocked services](#7-mocked-services-their-contracts-and-what-we-assumed), [Boleto validation](#8-boleto-validation), [Idempotency](#9-idempotency), [Testing](#10-testing), [Not built](#11-not-built).


## 2. Run it

Requirements: Docker Engine with Compose v2. No Java or Maven is needed on the host: the image is built by a multi-stage Dockerfile that uses the committed Maven wrapper, once per service (`--build-arg MODULE=payment`, and so on).

```bash
docker compose up --build      # Kafka (KRaft) + Postgres + four services
./smoke.sh                     # guided tour, needs only curl, grep, sed
./chaos.sh                     # stops one service at a time (see "Chaos" in section 4)
```

Compose uses healthchecks with `depends_on: service_healthy`, so each service starts only after the Kafka and Postgres it uses are ready (`mock-settlement` uses only Postgres). The five topics (`payment.commands`, `balance.commands`, `settlement.commands`, `payment.events`, `payment.dlq`, 3 partitions each) are created idempotently by the services at startup. Flyway creates each service's schema in its own database and seeds the accounts.

| Service | Port | What |
|---|---|---|
| `payment` | 8080 | Public API and Swagger UI |
| `balance` | 8081 | Accounts and reservations (Kafka consumer, internal HTTP API) |
| `settlement` | 8082 | Settlement participant (Kafka consumer) |
| `mock-settlement` | 8083 | Fake external settlement provider |

Each service module defaults to the port above (`server.port: ${SERVER_PORT:...}`), so the four `*ServiceApplication` classes can run side by side from an IDE. In compose every container sets `SERVER_PORT=8080` and the host port maps to it.

| URL | What |
|---|---|
| http://localhost:8080/swagger-ui/index.html | Swagger UI (`/swagger-ui.html` redirects there) |
| http://localhost:8080/api/v1/boletos?code=... | Inquiry |
| http://localhost:8080/actuator/health | Health (every service has its own, on its own port) |

Postgres is published on `localhost:5432` (user and password `boletopay`) and Kafka on `localhost:29092`, in case you want to look inside while a saga runs. One Postgres instance holds four databases, `payment`, `balance`, `settlement` and `mocksettlement`, created by `docker/postgres/init.sql`.

**Old volumes.** The Flyway history was squashed into one baseline per module, and the Postgres init script only runs on a fresh volume. If you ran an earlier version of the stack, run `docker compose down -v` first.

**Seeded accounts** (the only accounts that exist; the payer account is part of the payment request):

| Account | Balance |
|---|---|
| `ACC-001` | R$ 1,000,000.00 |
| `ACC-002` | R$ 100.00 |

Paying the R$ 150.00 demo boleto from `ACC-002` produces `REJECTED` with reason `INSUFFICIENT_FUNDS`.

**`./smoke.sh`** walks the whole demo and exits non-zero if any step does not behave as documented:

1. Inquiry of the happy-path boleto.
2. Payment that reaches `DONE`.
3. Payment of the `.66` boleto: `REJECTED`.
4. Payment of the `.77` boleto: settlement records the request, then the `POST` hangs past the client timeout. The saga parks in `SETTLEMENT_UNKNOWN` (`step: SETTLEMENT_OUTCOME_UNKNOWN`). The first query finds the payment `SETTLED` and the saga goes straight to `DONE`. On a fresh stack this took about 9 seconds from the payment request (the script prints the elapsed time).
5. Payment of the `.88` boleto: settlement refuses the `POST` without recording it, so the saga parks. The scheduler queries settlement (`NEVER_SEEN`), resends the same settlement key and settlement accepts it. The script asserts `resendCount >= 1` and `SETTLEMENT_OUTCOME_UNKNOWN` in the history. In this order the circuit breaker is usually open by the time the first query goes out (see section 5, "Retry, backoff, circuit breaker"), so the query is refused, the saga backs off 10s and the whole step took about 25 seconds in the run recorded here. With a closed breaker it is a few seconds. A resend that runs while the breaker is still open fails fast and is tried again, so the resend count can be 2.
6. Replay of step 2 with the same `Idempotency-Key`: same `workflowId`, no second saga.

**Tests.** `./mvnw verify` from the root runs unit tests (`*Test`, surefire) and integration tests (`*IT`, failsafe) of every module. The integration tests start their own Postgres 16 and Kafka 3.7 with Testcontainers, so they need a running Docker daemon but not the compose stack. Docker Engine 29 dropped the old API versions that earlier Testcontainers clients request, so the project pins Testcontainers 1.21.4 or newer. See section 10 for the per-module split.


## 3. Demo boletos

Failure paths are invisible unless they can be triggered on demand. The **amount in centavos**, genuinely parsed from the barcode, selects the behaviour of the mock settlement service. The barcode stays fully valid and its check digits still pass. The magic value is read only by the mock settlement service (`MockSettlementStore`); no production path branches on it.

These boletos are demo data generated for this project (bank 341, due 2030-12-31, see section 8 for the real-sample fixtures used to verify the validator). The `payerAccountId` is `ACC-001` below.

| Name | Code | Amount | Mock behaviour | Expected final state |
|---|---|---|---|---|
| `HAPPY_150_00` | `34190000090000000000000000000000931380000015000` | R$ 150.00 | Accepted (`202`), resolves `SETTLED` after `mock-settlement.resolve-after` (2s) | `DONE`, reservation `CAPTURED` |
| `REJECT_150_66` | `34190000090000000000000000000000131380000015066` | R$ 150.66 | Accepted, resolves `REJECTED` (business rejection, `.66`) | `REJECTED` (`SETTLEMENT_REJECTED`), reservation `RELEASED` |
| `PARK_150_77` | `34190000090000000000000000000000431380000015077` | R$ 150.77 | Records the request, then the `POST` hangs past the client timeout (`.77`) | `SETTLEMENT_UNKNOWN`, then `DONE` by the first query (about 9 s) |
| `RESEND_150_88` | `34190000090000000000000000000000831380000015088` | R$ 150.88 | Every `POST` for K is refused with `503` and not recorded, until a query for K has been made. After that, the `POST` is accepted (`.88`) | `SETTLEMENT_UNKNOWN`, query answers `NEVER_SEEN`, resend with the same key, `DONE` |
| `RETRY_150_99` | `34190000090000000000000000000000131380000015099` | R$ 150.99 | Two `503`s, then accepted (`.99`) | With a closed circuit breaker, `DONE` after retry with backoff, no parking. If the breaker is open, the `POST` is refused, the saga parks, the query answers `NEVER_SEEN` and the saga resends to `DONE`. |
| `ARRECADACAO_89_90` | `886700000005899000000005000000000000000000000000` | R$ 89.90 | Accepted, resolves `SETTLED` (cents `.90`) | `DONE`. Inquiry returns `dueDate.source = NOT_AVAILABLE` |

Insufficient funds is triggered by amount against the seeded balance (any of the boletos above from `ACC-002`).

**Inquiry**

```bash
curl -s "http://localhost:8080/api/v1/boletos?code=34190000090000000000000000000000931380000015000"
```

```json
{
  "normalizedBarcode": "****0000",
  "type": "BANK_TITULO",
  "valid": true,
  "amount": { "value": "150.00", "currency": "BRL", "source": "COMPUTED" },
  "dueDate": { "value": "2030-12-31", "source": "COMPUTED" },
  "beneficiario": { "name": "Benefici\u00e1rio Demo 341", "document": "****0199", "source": "MOCKED" }
}
```

The `code` parameter accepts the 44-digit barcode or the 47/48-digit linha digitável, with or without spaces, dots and hyphens. The response never contains the full barcode.

**Payment** (the `Idempotency-Key` header is required)

```bash
curl -s -X POST http://localhost:8080/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $(cat /proc/sys/kernel/random/uuid)" \
  -d '{"code":"34190000090000000000000000000000431380000015077","payerAccountId":"ACC-001"}'
```

```json
{ "workflowId": "d13dd786-a0d0-40cf-a3d8-f56595392c57", "status": "RECEIVED" }
```

`202` on creation. A replay with the same key and body returns `200` with the original `workflowId` and its current status. The same key with a different body returns `409`. `payerAccountId` must be 1 to 64 letters, digits or hyphens (`ACC-001`), otherwise the request answers `400` `INVALID_REQUEST_BODY`. With balance unreachable it answers `503` `BALANCE_UNAVAILABLE` and stores nothing.

**Status**

```bash
curl -s "http://localhost:8080/api/v1/payments/status?workflowId=d13dd786-a0d0-40cf-a3d8-f56595392c57"
```

The response has these fields: `workflowId`, `status` (saga state), `step` (the last trigger applied), `reason` (set on `REJECTED`), `reservation` (`HELD`, `CAPTURED`, `RELEASED`, `null`, or `UNKNOWN` when balance is unreachable), `attempts` (inconclusive follow-up attempts, such as an unreachable settlement), `resendCount`, `deadline` (the give-up deadline) and `history` (each transition with `from`, `to`, `trigger` and `at`). `RESERVED_BALANCE` is a state the saga rests in until settlement accepts the request, so it shows in `history` and in `status` for a moment on every payment.

Poll the status of the `.77` payment every second to watch it sit in `RESERVED_BALANCE`, then go to `SETTLEMENT_UNKNOWN` (`step: SETTLEMENT_OUTCOME_UNKNOWN`) when the participant gives up on the `POST`, then to `DONE` when the first query finds it `SETTLED`. A default payment goes `RESERVED_BALANCE`, `SETTLEMENT_SENT`, `DONE`.


## 4. Architecture

Grey boxes are mocked. The settlement provider is a separate HTTP service (`mock-settlement`), the beneficiário registry is an in-process fake. Both sit behind real interfaces so the mocking is visible rather than assumed.

### Modules

The repository is a Maven multi-module build. Each service has its own `src/main/java/com/boletopay` tree, its own `pom.xml`, `application.yml` and Flyway scripts.

| Module | What |
|---|---|
| `shared` | Library, not deployed. Message contracts, the outbox, Kafka config (`boletopay-shared.yml`), `Masking`. |
| `payment` | Service on 8080. Public API, saga orchestration, settlement scheduler. |
| `balance` | Service on 8081. Reserve, capture and release funds. |
| `settlement` | Service on 8082. Calls the provider with retry and circuit breaker. |
| `mock-settlement` | Service on 8083. Fake external provider. No Kafka and no dependency on `shared`. |
| `all-in-one` | Assembles the four in one JVM and one database (`boletopay`). Not deployed. Owns the integration tests, `ArchitectureTest` and `ReadmeTest`. |

Build one service with `./mvnw -pl payment -am package`. Each service has its own database on the shared Postgres (`payment`, `balance`, `settlement`, `mocksettlement`) and its own outbox table, so no service reads another's data. Flyway scripts live in each module's `db/migration` and use version namespaces so they can merge in `all-in-one`: outbox `V1`, payment `V100`, balance `V200`, mock settlement `V400`.

### Bounded contexts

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

### C4 level 1: system context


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


### C4 level 2: containers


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


### Kafka topology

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
the idempotent consumers absorb (see section 9). A message that cannot be
decoded goes to `payment.dlq` at once. A transient database failure (Postgres
down, connection or transaction cannot be obtained, query timeout) is retried
in place with no time limit (500ms, x2, at most 10s apart), so the message is
processed once Postgres is back. Any other processing failure (a bug) is
retried the same way for 2 minutes and then goes to `payment.dlq`, and the
saga stays visibly in its current state.

### Chaos

`./chaos.sh` runs against a stack started with `docker compose up -d --wait`. It stops one service at a time, checks the saga copes, and starts everything again on exit, pass or fail. It needs curl, grep, sed and `docker compose` (it reads the balance with `docker compose exec postgres psql`).

| # | Scenario | What it proves |
|---|---|---|
| 1 | Balance down at the door | `POST /api/v1/payments` answers `503` `BALANCE_UNAVAILABLE` and stores nothing. After balance is back, the same `Idempotency-Key` gets `202` and the saga reaches `DONE`. |
| 2 | Status survives balance down | The status of a `DONE` saga answers `200` with `reservation: "UNKNOWN"`. |
| 3 | Settlement down mid-saga | The saga rests in `RESERVED_BALANCE` with funds held (checked for 8s, the accept timeout is 30s). When settlement is back it reaches `DONE`. |
| 4 | Payment killed after accepting the request | The saga recovers through payment's own outbox and the step timeout, and reaches `DONE`. |
| 5 | Settlement provider down | The saga parks in `SETTLEMENT_UNKNOWN` in about 5s, after settlement exhausts its retries and reports the outcome as unknown. The balance does not move while parked. When the provider is back, the saga reaches `DONE` with the reservation `CAPTURED`. |

After a restart the script gives a `503` from payment a 3s grace and prints how many retries the `POST` needed. With the DNS setting described under "With balance down" it needs none.

### Transactional outbox



Every component that changes state **and** emits a message does both in
**one** Postgres transaction: the business change plus an `outbox` row. The
Outbox Dispatcher then publishes rows to Kafka. This closes the gap where the
database commits but the broker publish fails, or the broker publish
succeeds but the database rolls back. It applies to the orchestrator and to
every participant. Without it, a balance participant could hold funds and
then crash before announcing `BalanceReserved`.


```
outbox(id, saga_id, topic, payload, status, attempts, next_attempt_at, published_at)
```

#### Failure and retry

| Failure | What happens | Who retries |
|---|---|---|
| The transaction itself fails (Postgres down, constraint violation) | Nothing commits: no state change, no outbox row | The caller. The API client retries with the same `Idempotency-Key`. A consumer leaves its offset uncommitted and Kafka redelivers. |
| Row committed, publish fails (broker down, timeout) | Row stays `PENDING`, however long the outage lasts | The dispatcher, on a later poll, with backoff capped at 60s |
| Publish succeeded, crash before marking the row published | Row is published again | Nobody needs to. Consumers dedupe (idempotency layer 2) |
| Row can never be published (serialisation error, oversized record, invalid topic) | After N attempts the row is marked `FAILED` and logged at error level | A human. The saga stays visibly in its current state on the status endpoint. |

Dispatcher rules:

- **Confirmed send.** Producer uses `acks=all` and `enable.idempotence=true`.
  The dispatcher waits for the broker ack (`send().get(timeout)`) before
  setting `published_at`. A row is never marked published on hope.
- **Backoff.** A failed send increments `attempts` and pushes
  `next_attempt_at` out exponentially (capped at 60s), so a broker outage
  does not hot-loop. Only a non-retriable error (serialisation, record too
  large, invalid topic) can make a row `FAILED`. A retriable one (broker
  down, timeout) keeps the row `PENDING` past N attempts, logged at error
  level, so a long outage delays sagas but never strands them.
- **Per-saga ordering.** Rows are published in `id` order per saga. If one
  row of a saga fails, that saga's later rows wait. Other sagas keep
  flowing.
- **Single dispatcher.** Exactly one dispatcher runs at a time, enforced by a
  Postgres advisory lock. Two dispatchers claiming rows with `SKIP LOCKED`
  could publish two events of the same saga out of order. Partitioning the
  outbox by saga id across dispatchers is the production path, noted and not
  built.

#### Dispatcher read cycle

The dispatcher is the only reader of the outbox. A `@Scheduled` poll runs
every 200ms. Each cycle is one transaction:

```sql
-- 1. Single dispatcher. If another instance holds the lock, skip this cycle.
SELECT pg_try_advisory_xact_lock(4242);

-- 2. Oldest unsent row per saga, only if no earlier row of that saga
--    is still pending or has failed.
SELECT * FROM (
  SELECT DISTINCT ON (saga_id) *
  FROM outbox
  WHERE status IN ('PENDING', 'FAILED')
  ORDER BY saga_id, id
) head
WHERE head.status = 'PENDING'
  AND head.next_attempt_at <= now()
ORDER BY head.id
LIMIT 100;
```

3. Send every selected row (topic from the row, key `saga_id`) and wait for
   all broker acks, bounded by a 5s timeout.
4. Per row: on ack, `status = 'PUBLISHED'` and `published_at = now()`. On
   failure, `attempts + 1` and `next_attempt_at = now() + backoff`, or
   `status = 'FAILED'` after N attempts when the error is non-retriable.
5. Commit, which also releases the advisory lock.

Why it is shaped this way:

- **One row per saga per cycle.** Sends within a batch are concurrent, so
  two rows of the same saga in one batch could reach Kafka out of order if
  the first failed. Costs nothing in practice: a saga normally has a single
  unsent row, because each step waits for the previous reply.
- **A `FAILED` row blocks its saga's later rows.** The saga stays visibly
  stuck rather than skipping a step.
- **A commit failure after the acks** re-sends those rows next cycle. That is
  the at-least-once case the idempotent consumers absorb.
- **Kafka sends inside the open transaction** hold one connection for at
  most ~5s per batch. Acceptable at this scale.

```sql
CREATE INDEX outbox_unsent ON outbox (saga_id, id) WHERE status <> 'PUBLISHED';
```

The partial index keeps polling cheap regardless of how many rows have been
published. Published rows are kept, so the demo can show what was sent.
Production would delete them after a retention window.

#### Alternatives considered for reading the outbox

| Option | Why not chosen |
|---|---|
| **Publish right after commit, sweeper for leftovers.** The writer sends in `afterCommit` and deletes the row on ack. The poller only picks up rows the immediate send missed. | Lower latency, but two publishers can race. Per-saga ordering then rests on the "one unsent row per saga" invariant holding forever, and the sweeper needs a grace period to avoid re-sending rows whose immediate send is still in progress. More moving parts for a 200ms gain. |
| **CDC with Debezium.** Kafka Connect reads the Postgres WAL and routes outbox rows with the Outbox Event Router. | The production-grade answer: WAL commit order, one publisher, no polling. Rejected for this exercise because it adds a Kafka Connect JVM and a connector-registration step to the cold start (a hard acceptance criterion), and it moves the retry story from readable code into connector configuration. Named in the README as the production path. |
| **`LISTEN/NOTIFY`** to wake the poller. | Saves at most 200ms per hop and adds a dedicated listening connection. Not worth it for the demo. |

---


Defaults in the code: poll every 200ms, 5s send timeout, 100 rows per cycle, 10 attempts before a row with a non-retriable error becomes `FAILED`, advisory lock key `4242`.


## 5. The saga

An orchestrator with a persisted transition table. A single `SagaOrchestratorService` owns all state transitions; participants (validation, balance, settlement) are independent Kafka consumers that do work and report results back. Legal transitions live in one class (`TransitionTable`), and every message is published through the transactional outbox.

### Components

| Component | Does | Never does |
|---|---|---|
| **Orchestrator** (`SagaOrchestratorService`) | Owns the transition function. Writes saga state, transition history, the settlement key, and outbox rows (commands). | Calls external services. All its I/O is Postgres. |
| **Validation Participant** (`ValidateBarcode`) | Re-validates the barcode, reports the result. | Touches saga state. |
| **Balance Participant** (`ReserveBalance`, `CaptureReservation`, `ReleaseReservation`) | Reserves, captures and releases funds. | Touches saga state. |
| **Settlement Participant** (`SettlePayment`, `QuerySettlement`, `CancelSettlement`, using the `SettlementProvider` port) | Runs each command as one HTTP call with retry and circuit breaker, then writes one outbox row with the reply. | Keeps state of its own, or decides what a reply means for the saga. |
| **Settlement Scheduler** (`ReconcileSettlements`, triggered by `ReconciliationScheduler`) | Claims sagas that are waiting on settlement and hands each to the orchestrator's `followUp`, which times out an unaccepted `SettlePayment` or appends a `QuerySettlement` to the outbox. | Calls settlement, or writes saga state itself. |
| **Outbox Dispatcher** | Publishes committed outbox rows to Kafka. | Knows anything about sagas. |

The REST API starts a saga by calling the orchestrator's `start` function
in-process. It does not insert the saga row itself, so the single-writer
property holds from the very first state.

**Why settlement is a participant, not an orchestrator call.** A settlement
call can take ~8s with retries (see the timing table below). Inside the orchestrator it would hold
the orchestrator's Kafka partitions, stalling validation and balance steps of
unrelated sagas. As a participant on its own topic, its slowness is isolated,
retry and circuit breaker sit next to the call they protect, and the
orchestrator stays a pure state machine over Postgres.

**Why the orchestrator polls.** Settlement is asynchronous: it answers a
request with `202 Accepted` and the outcome is read later. The orchestrator
owns time (timers, timeouts, deadlines) and the participant stays a stateless
request and reply. So the orchestrator's scheduler decides when to ask, and
asks by sending `QuerySettlement` commands. There is no webhook and no pending
table in the participant.

### Commands and events

| Message | Kind | Topic | Producer → Consumer |
|---|---|---|---|
| `ValidateBarcode` | command | `payment.commands` | Orchestrator → Validation |
| `ReserveBalance` | command | `balance.commands` | Orchestrator → Balance |
| `CaptureReservation` | command | `balance.commands` | Orchestrator → Balance |
| `ReleaseReservation` | command | `balance.commands` | Orchestrator → Balance |
| `SettlePayment` | command | `settlement.commands` | Orchestrator → Settlement |
| `QuerySettlement` | command | `settlement.commands` | Orchestrator → Settlement |
| `CancelSettlement` | command | `settlement.commands` | Orchestrator → Settlement |
| `BarcodeValidated` / `BarcodeInvalid` | event | `payment.events` | Validation → Orchestrator |
| `BalanceReserved` / `InsufficientFunds` | event | `payment.events` | Balance → Orchestrator |
| `SettlementAccepted` / `SettlementOutcomeUnknown` | event | `payment.events` | Settlement → Orchestrator (answers to `SettlePayment`) |
| `SettlementStatus` (`SETTLED`, `REJECTED`, `IN_FLIGHT`, `NEVER_SEEN`, `UNREACHABLE`) | event | `payment.events` | Settlement → Orchestrator (answer to `QuerySettlement`) |
| `SettlementCancelResult` (`CANCELLED`, `ALREADY_SETTLED`, `ALREADY_REJECTED`, `IN_FLIGHT`, `UNREACHABLE`) | event | `payment.events` | Settlement → Orchestrator (answer to `CancelSettlement`) |
| `ReservationCaptured` / `ReservationReleased` | event | `payment.events` | Balance → Orchestrator (recorded in history; ends the terminal saga's follow-up) |

### States

| State | Meaning | Terminal |
|---|---|---|
| `RECEIVED` | Request accepted, saga created | no |
| `VALIDATED` | Barcode valid | no |
| `RESERVED_BALANCE` | Funds held, settlement key saved, `SettlePayment` committed to the outbox. Waiting for settlement to accept it | no |
| `SETTLEMENT_SENT` | Settlement accepted the request (`202`). Its outcome is pending and the scheduler polls for it | no |
| `SETTLEMENT_UNKNOWN` | Settlement said it gave up on the call, or never accepted in time. **We do not know whether settlement has the request**, so the scheduler asks | no |
| `DONE` | Settled. `CaptureReservation` committed to the outbox | **yes** |
| `REJECTED` | Failed. If funds were held, `ReleaseReservation` committed to the outbox | **yes** |

`SETTLEMENT_UNKNOWN` is the state this design exists to make possible. It is
not an error state. It is an honest one. The two waiting states stay apart:
`SETTLEMENT_SENT` means settlement has the request and the outcome is pending,
`SETTLEMENT_UNKNOWN` means we do not know whether settlement has it. A saga
in `RESERVED_BALANCE` still expects the acceptance. Once settlement reports that it gave up on the call
(`SettlementOutcomeUnknown`), or no acceptance arrives within
`saga.accept-timeout` (`SETTLEMENT_TIMED_OUT`), the saga is *parked* in
`SETTLEMENT_UNKNOWN` and the scheduler asks settlement what it knows. Every entry into
`SETTLEMENT_UNKNOWN` is a transition in the history, so the status endpoint
shows why a saga parked.

`DONE` and `REJECTED` are written together with the capture or release
command, in one transaction. Delivery of that command is guaranteed by the
outbox and the balance participant applies it idempotently, so the
reservation always reaches its matching end state. Capture and release are
bookkeeping on our own balance tables and have no business failure mode. The status
endpoint reports the reservation state alongside the saga state.

### Transitions

Every transition has exactly one target state. Arrows are labelled with the
trigger recorded in the history.

```
RECEIVED ──BARCODE_VALIDATED──► VALIDATED          + ReserveBalance
         ├─BARCODE_INVALID────► REJECTED           (reason: INVALID_BARCODE)
         └─DEADLINE_PASSED────► REJECTED           (reason: VALIDATION_ABANDONED)

VALIDATED ──BALANCE_RESERVED──► RESERVED_BALANCE   + key K + SettlePayment(K)
          └─INSUFFICIENT_FUNDS► REJECTED           (reason: INSUFFICIENT_FUNDS)

RESERVED_BALANCE ──SETTLEMENT_ACCEPTED───────► SETTLEMENT_SENT
                 ├─SETTLEMENT_OUTCOME_UNKNOWN─► SETTLEMENT_UNKNOWN   (POST failed after retries)
                 └─SETTLEMENT_TIMED_OUT───────► SETTLEMENT_UNKNOWN   (no acceptance by next_attempt_at)

SETTLEMENT_SENT ──SETTLEMENT_CONFIRMED──► DONE      + CaptureReservation
                ├─SETTLEMENT_REJECTED───► REJECTED  + ReleaseReservation (SETTLEMENT_REJECTED)
                ├─SETTLEMENT_NOT_SEEN───► RESERVED_BALANCE + SettlePayment(K)   (should not happen, logged as error)
                └─SETTLEMENT_CANCELLED──► REJECTED  + ReleaseReservation (SETTLEMENT_ABANDONED)

SETTLEMENT_UNKNOWN ──SETTLEMENT_CONFIRMED──► DONE      + CaptureReservation
                   ├─SETTLEMENT_REJECTED───► REJECTED  + ReleaseReservation (SETTLEMENT_REJECTED)
                   ├─SETTLEMENT_NOT_SEEN───► RESERVED_BALANCE + SettlePayment(K)   (resend, same K)
                   ├─SETTLEMENT_ACCEPTED───► SETTLEMENT_SENT   (late acceptance, or the query found IN_FLIGHT)
                   └─SETTLEMENT_CANCELLED──► REJECTED  + ReleaseReservation (SETTLEMENT_ABANDONED)
```

`IN_FLIGHT` from a query is not a transition in `SETTLEMENT_SENT`: it only
reschedules the next poll. In `SETTLEMENT_UNKNOWN`, `IN_FLIGHT` proves
settlement has the request, so it applies `SETTLEMENT_ACCEPTED` and the saga
moves to `SETTLEMENT_SENT`.

`RESERVED_BALANCE` does not accept an outcome directly. Outcomes only arrive
as answers to a query, and queries are only sent in `SETTLEMENT_SENT` and
`SETTLEMENT_UNKNOWN`.

How the orchestrator maps the answer to a `QuerySettlement`:

| Reply | `SETTLEMENT_SENT` | `SETTLEMENT_UNKNOWN` |
|---|---|---|
| `SETTLED` | `SETTLEMENT_CONFIRMED` | `SETTLEMENT_CONFIRMED` |
| `REJECTED` | `SETTLEMENT_REJECTED` | `SETTLEMENT_REJECTED` |
| `IN_FLIGHT` | stays, next poll in `saga.poll-interval` (past the deadline: backoff) | `SETTLEMENT_ACCEPTED` |
| `NEVER_SEEN`, before the deadline | `SETTLEMENT_NOT_SEEN` plus an error log | `SETTLEMENT_NOT_SEEN` |
| `NEVER_SEEN`, past the deadline | appends `CancelSettlement(K)` | appends `CancelSettlement(K)` |
| `UNREACHABLE` | stays, backoff | stays, backoff |

Replies in any other state are ignored by the transition table, so a
duplicate or stale reply (a re-claim after a lost reply, two queries in
flight) is harmless. The one stale reply that is not a no-op, a `NEVER_SEEN`
landing in `SETTLEMENT_SENT`, causes a resend. That is safe because a repeated
`POST` for a key settlement already holds is idempotent (section 7).

Any transition not drawn above is illegal and must be rejected by the
orchestrator's guard (and asserted in tests, see section 10). In particular both `DONE`
and `REJECTED` are absorbing: a late-arriving event targeting an
already-terminal saga is a logged no-op, never a transition. This is what
makes at-least-once Kafka delivery safe.

**The critical asymmetry:** a *rejection* is a business answer and
compensates. A *timeout* is the absence of an answer and must not.

**`VALIDATED` to `RESERVED_BALANCE` in one transaction.** When
`BalanceReserved` arrives, the orchestrator, in a single transaction:

1. moves `VALIDATED` to `RESERVED_BALANCE`, recording the step in the transition history,
2. mints and saves the settlement key,
3. inserts the `SettlePayment` outbox row.

If these were separate transactions, a crash between them would leave a saga
in `RESERVED_BALANCE` with no pending command. With them together, a saga in
`RESERVED_BALANCE` always has a command on its way, and if settlement never
accepts it, `next_attempt_at` (now + `saga.accept-timeout`) times the saga out
into `SETTLEMENT_UNKNOWN` instead of leaving it there forever.

Because the key and the command commit together, a saga in
`RESERVED_BALANCE`, `SETTLEMENT_SENT` or `SETTLEMENT_UNKNOWN` always has a key we can ask settlement about, whether or
not the command has been published or executed yet.

**When the scheduler acts.** `next_attempt_at` is the only schedule. The
scheduler claims every saga whose `next_attempt_at` has passed. It is set in
every non-terminal state and, in `DONE` or `REJECTED`, only until balance
confirms the capture or release. Once nothing is left to do it is null.
For a `RECEIVED` or `VALIDATED` saga it is the step timeout: once it passes,
the orchestrator sends `ValidateBarcode` or `ReserveBalance` again. Both
participants are idempotent (balance dedupes on the saga id), so a lost
reply costs one more round trip and never a second debit. Past the give-up
deadline a `RECEIVED` saga is rejected (`DEADLINE_PASSED`, reason
`VALIDATION_ABANDONED`), since no funds are held yet. A `VALIDATED` saga
keeps asking, because balance may already hold the funds. For a
`RESERVED_BALANCE` saga it is the acceptance deadline: once it passes, the
orchestrator applies `SETTLEMENT_TIMED_OUT`. For the other two it is when to
ask settlement next:

| The saga just got | `next_attempt_at` | Why |
|---|---|---|
| Created in `RECEIVED`, or entered `VALIDATED` | now + `saga.step-timeout` (30s) | The participant gets time to reply |
| Entered `DONE` or `REJECTED` with `CaptureReservation` or `ReleaseReservation` | now + `saga.step-timeout` (30s) | Balance gets time to confirm; the scheduler resends the command until it does |
| `ReservationCaptured` or `ReservationReleased` received, or entered `REJECTED` with no funds held | null | Nothing left to do |
| A step command resent, saga in `RECEIVED` or `VALIDATED` | now + `saga.step-timeout` (30s) | Same wait for the resend |
| `SettlePayment` committed (first send or resend), saga in `RESERVED_BALANCE` | now + `saga.accept-timeout` (30s) | Settlement gets time to accept |
| `SETTLEMENT_ACCEPTED`, saga in `SETTLEMENT_SENT` | now + `saga.poll-interval` (2s) | First poll shortly after acceptance |
| `IN_FLIGHT` in `SETTLEMENT_SENT` | now + `saga.poll-interval` (2s), fixed | Settlement is working on it, no backoff |
| `IN_FLIGHT` in `SETTLEMENT_SENT`, past the deadline | now + backoff (as for an inconclusive reply) | Still nothing to cancel, but no 2s poll forever |
| Any entry into `SETTLEMENT_UNKNOWN` | now (`attempts = 0`) | No acceptance is coming, ask settlement |
| An inconclusive reply (`UNREACHABLE`, cancel `IN_FLIGHT`) | now + backoff (10s after the first, doubling, capped at 5 minutes) | No hot loop against a struggling settlement service |

A saga whose reply was lost (participant crashed between the call and its
outbox write, message stuck in the DLQ) is claimed again once its lease
expires (`reconciliation.lease`, 30s) and asked the same question.
`reconciliation.interval` is 1s, below `saga.poll-interval`, so a poll is
never late by more than a scheduler tick.

### Settlement key ownership

The settlement key is **minted by us** and **saved before any settle call
can happen**, because the `SettlePayment` command carrying it only exists
once that transaction commits.

This ordering is the load-bearing detail of the whole design. A key issued
by the settlement service is useless when the service hangs before
responding, there would be nothing to ask about. Because we mint and save
first:

- every retry, every redelivered `SettlePayment` and every scheduler resend
  reuses the same key, so the settlement service can dedupe;
- a crash anywhere after the commit still leaves a durable record of what to
  ask about;
- the scheduler always has a question it can pose.

The key is deterministic, derived from the saga id.

### Retry, backoff, circuit breaker

Resilience4j, inside the Settlement Participant. Retry with exponential
backoff and jitter on transport failures only (listed below), **never** on an explicit
business rejection, which is a final answer. A circuit breaker guards the
settlement client.

When retries are exhausted or the circuit is open for a `SettlePayment`, the participant reports
`SettlementOutcomeUnknown` and the orchestrator parks the saga. It does
**not** compensate. When a `QuerySettlement` or `CancelSettlement` fails the same way, the
participant replies `UNREACHABLE` and the saga stays where it is with a backoff.

In the code, Retry wraps the CircuitBreaker, so every attempt counts against the breaker window. All three calls (`POST`, `GET`, cancel) share one breaker. Defaults: 3 attempts, 500ms initial backoff, multiplier 2, 20% jitter; circuit with a 10-call count window, 50% failure threshold, minimum 5 calls and 10s open state. Only transport failures (timeout, connect error, 4xx, 5xx, a `POST` that does not answer `202`, a query or cancel without a readable `status`) count as failures and are retried.

| Setting | Default | Why |
|---|---|---|
| Outbox poll interval | 200ms | Hops feel immediate in a demo |
| Settlement call timeout | 2s | Fails fast enough to watch |
| Retry attempts | 3 | Visible in logs without tedium |
| Backoff | 500ms, x2, 20% jitter | Park reached in about 7.5s |
| Circuit breaker | 10-call window, 50% threshold, minimum 5 calls | The polling `GET`s count too, so how many successes sit in the window when a `.77` or `.88` fails depends on timing. Failed calls from one of those payments can open the breaker, and the next query is then refused and backs off. This is why the `.88` step of `./smoke.sh` is slower than the others. |
| Circuit open duration | 10s | Long enough to observe, short enough to recover |
| Accept timeout (`saga.accept-timeout`) | 30s | Well past the retry budget, so the scheduler does not race a live `POST` |
| Poll interval (`saga.poll-interval`) | 2s | Matches the mock's `resolve-after`, so a default payment is settled by the second or third poll |
| Scheduler interval (`reconciliation.interval`) | 1s | Must not exceed the poll interval |
| Step timeout (`saga.step-timeout`) | 30s | Validation and reservation answer in milliseconds, so 30s only fires when a message was lost |
| Scheduler lease (`reconciliation.lease`) | 30s | A lost reply re-claims the saga after the lease |
| Settlement window (give-up deadline) | 30 min | Long enough for any transient outage. Exercised in tests with an injected `Clock`. |

All of them are externalised to configuration: `outbox.poll-interval`, `settlement.timeout`, `settlement.retry.*`, `settlement.circuit-breaker.*` (window type and size, failure rate threshold, minimum calls, open duration), `saga.accept-timeout`, `saga.poll-interval`, `saga.step-timeout`, `saga.settlement-window`, `reconciliation.interval`, `reconciliation.lease`, `reconciliation.batch` and, for the mock, `mock-settlement.resolve-after` (2s) and `mock-settlement.hang` (5s). The backoff multiplier (2) and jitter (20%) are fixed in code. The `.77` sequence parks after about 7.5s and is resolved by the first query.

### Settlement scheduler

A `@Scheduled` job that follows up sagas waiting on settlement. One round:

1. **Claim.** In a short transaction, select due sagas (`next_attempt_at` passed)
   with `FOR UPDATE SKIP LOCKED` (so multiple instances cannot claim the same
   saga) and push their `next_attempt_at` forward as a lease. Commit.
2. **Follow up.** For each claimed saga, the orchestrator locks the row and, in one transaction:
   - in `RECEIVED` or `VALIDATED`, appends the step's command again, unless one is still unsent (in `RECEIVED` past the deadline, applies `DEADLINE_PASSED`);
   - in `RESERVED_BALANCE`, applies `SETTLEMENT_TIMED_OUT`;
   - in `DONE` or `REJECTED`, appends `CaptureReservation` or `ReleaseReservation` again, unless one is still unsent;
   - in `SETTLEMENT_SENT` or `SETTLEMENT_UNKNOWN`, appends a `QuerySettlement(K)` to the outbox, unless one is still unsent.
3. **Reply.** The settlement participant queries settlement and publishes a `SettlementStatus`. The orchestrator maps it with the table in "Transitions". Only past the give-up
   deadline does a `NEVER_SEEN` lead to `CancelSettlement(K)`.

The scheduler makes no HTTP calls, so a hanging settlement service cannot stall it. It keeps the second thread of the pool (`spring.task.scheduling.pool.size: 2`) so a large claim batch (up to 20 sagas) does not delay the outbox dispatcher. `SchedulerClaimIT` checks that a run claims every waiting state and makes no HTTP call.

The settlement service's contract has three operations, all addressed by
our key K:

| Operation | Asks | Returns |
|---|---|---|
| `POST` (`SettlePayment`) | Pay this, once | `202`, the request is accepted. Dedupes on K. The outcome is read later. |
| `GET` (`QuerySettlement`) | What do you know about K, right now? | `SETTLED`, `REJECTED`, `IN_FLIGHT`, `NEVER_SEEN` |
| cancel (`CancelSettlement`) | Never execute K from now on | `CANCELLED`, `ALREADY_SETTLED`, `ALREADY_REJECTED`, `IN_FLIGHT` |

#### `NEVER_SEEN` before the deadline: resend

`NEVER_SEEN` means our request was lost on the way. The payer still wants
the boleto paid and the funds are still held, so the right move is forward
recovery, not compensation. The saga goes back to `RESERVED_BALANCE`, the
orchestrator commits a new `SettlePayment(K)` outbox row with the **same
key K**, and the resend gets a fresh `saga.accept-timeout`. If the original request surfaces later, settlement sees K
twice and executes it once.

The resend is skipped if the saga already has an unsent `SettlePayment` row
in the outbox: that message has not been lost, only delayed, and a second
copy would add nothing. Each resend increments a resend counter shown by the
status endpoint.

#### Give-up deadline: fence, then compensate

Funds cannot stay held forever. Every saga carries a **give-up deadline**:
`created_at + settlement window` (config, default 30 minutes). Boleto due
dates are deliberately not used: overdue boletos can usually still be paid,
and arrecadação boletos carry no due date at all.

Past the deadline, the saga stops resending. To refund it must be
certain the payment can never happen later, and `NEVER_SEEN` does not give
that certainty. It describes only the moment of the query. A `settle(K)` sent
earlier may still be on its way (stuck in the network, in Kafka, or in a
participant paused mid-call), and a timeout only tells us we stopped
waiting, not that the request disappeared. Refunding on `NEVER_SEEN` alone
risks the payer being refunded and the boleto being paid.

So the orchestrator sends `CancelSettlement(K)`, the **fence**. Settlement atomically
marks K as cancelled unless it already handled K:

| `SettlementCancelResult` | Meaning | Saga goes to |
|---|---|---|
| `CANCELLED` | K never executed and now never will. A query for K answers `REJECTED` from now on. | `REJECTED` + release (reason `SETTLEMENT_ABANDONED`) |
| `ALREADY_SETTLED` | Settlement won the race | `DONE` + capture |
| `IN_FLIGHT` | Settlement is processing K right now | stays, asked again with backoff |
| `ALREADY_REJECTED` | Settlement refused K in the meantime | `REJECTED` + release (reason `SETTLEMENT_REJECTED`) |
| `UNREACHABLE` | The cancel could not be delivered | stays, asked again with backoff |

Only after `CANCELLED` is compensation safe. A delayed `SettlePayment(K)` afterwards
is answered `202` by the mock (a repeated `POST` is idempotent), so the participant publishes
`SettlementAccepted`, which the orchestrator ignores because the saga is already
terminal. Settlement still reports K as `REJECTED`, so nothing is paid.

Cancel stays gated on `NEVER_SEEN` past the deadline. A request settlement
still holds (`IN_FLIGHT`) keeps being polled with funds held. Past the deadline the polls back off like an inconclusive reply (10s, doubling, capped at 5 minutes), and only the first one is logged as a warning.

If settlement is unreachable past the deadline, the saga stays parked with
funds held. Without a successful `cancel` there is no safe refund. This is
logged at error level and visible on the status endpoint.

Waiting sagas carry an attempt counter and a next-attempt timestamp with
backoff, so a persistently unreachable settlement service does not produce a
hot loop.

### Sequence diagrams


Every arrow below exists in the code. Arrows into Kafka always come from the
Outbox Dispatcher, never directly from the component that decided to send.
The first diagram shows the relay mechanics once. Later diagrams draw each hop as
"transaction with outbox row", then "dispatcher publishes".


#### Outbox relay


```mermaid
sequenceDiagram
    autonumber
    participant W as Writer (Orchestrator or Participant)
    participant DB as Postgres
    participant D as Outbox Dispatcher
    participant K as Kafka

    W->>DB: BEGIN, business change + INSERT outbox row, COMMIT
    Note over W,DB: One transaction. Both or neither.

    loop Every poll interval
        D->>DB: Advisory lock, select oldest unsent row per saga
        D->>K: send(row), wait for broker ack
        alt Broker acks
            D->>DB: status PUBLISHED, set published_at
        else Send fails or times out
            D->>DB: attempts + 1, next_attempt_at with backoff
            Note over D,DB: Later rows of this saga wait.<br/>Other sagas keep flowing.
        end
    end

    Note over D,K: Crash after the ack but before setting published_at<br/>sends the row again. Consumers dedupe.
```

#### Happy path

The diagram shows the acceptance first, then the polling.

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant API
    participant O as Orchestrator
    participant DB as Postgres
    participant D as Outbox Dispatcher
    participant K as Kafka
    participant B as Validation + Balance
    participant SP as Settlement Participant
    participant S as Settlement (mock)

    C->>API: POST /payments (Idempotency-Key)
    API->>O: start(request)
    O->>DB: tx: idempotency key + saga RECEIVED + outbox(ValidateBarcode)
    API-->>C: 202 { workflowId }

    D->>K: publish ValidateBarcode
    K->>B: ValidateBarcode
    B->>DB: tx: outbox(BarcodeValidated)
    D->>K: publish BarcodeValidated
    K->>O: BarcodeValidated
    O->>DB: tx: RECEIVED → VALIDATED + outbox(ReserveBalance)

    D->>K: publish ReserveBalance
    K->>B: ReserveBalance
    B->>DB: tx: reservation R HELD (unique per saga) + outbox(BalanceReserved)
    D->>K: publish BalanceReserved
    K->>O: BalanceReserved
    O->>DB: tx: VALIDATED → RESERVED_BALANCE<br/>+ settlement key K + outbox(SettlePayment)<br/>+ next_attempt_at = now + accept-timeout
    Note over O,DB: K is saved before any settle call can exist,<br/>so we can always ask settlement about K later.

    D->>K: publish SettlePayment(K)
    K->>SP: SettlePayment(K)
    SP->>S: POST /settlements/K
    S-->>SP: 202 Accepted (IN_FLIGHT)
    SP->>DB: tx: outbox(SettlementAccepted)
    D->>K: publish SettlementAccepted
    K->>O: SettlementAccepted
    O->>DB: tx: RESERVED_BALANCE → SETTLEMENT_SENT<br/>next_attempt_at = now + poll-interval

    loop Scheduler, until settlement has an outcome
        O->>DB: tx: claim due saga, outbox(QuerySettlement(K))
        D->>K: publish QuerySettlement(K)
        K->>SP: QuerySettlement(K)
        SP->>S: GET /settlements/K
        S-->>SP: IN_FLIGHT, then SETTLED once resolve-after has passed
        SP->>DB: tx: outbox(SettlementStatus)
        D->>K: publish SettlementStatus
        K->>O: SettlementStatus
        Note over O,DB: IN_FLIGHT: stay, next poll in poll-interval
    end

    O->>DB: tx: SETTLEMENT_SENT → DONE + outbox(CaptureReservation)<br/>(on SettlementStatus SETTLED)

    D->>K: publish CaptureReservation
    K->>B: CaptureReservation
    B->>DB: tx: R HELD → CAPTURED + outbox(ReservationCaptured)

    C->>API: GET /payments/status?workflowId=…
    API->>DB: read saga
    API-->>C: { status: DONE, reservation: CAPTURED }
```


#### Settlement rejects: compensation


```mermaid
sequenceDiagram
    autonumber
    participant O as Orchestrator
    participant DB as Postgres
    participant D as Outbox Dispatcher
    participant K as Kafka
    participant SP as Settlement Participant
    participant S as Settlement (mock)
    participant B as Balance Participant

    Note over O,DB: State = SETTLEMENT_SENT, key K saved,<br/>settlement accepted K (202)
    O->>DB: tx: claim due saga, outbox(QuerySettlement(K))
    D->>K: publish QuerySettlement(K)
    K->>SP: QuerySettlement(K)
    SP->>S: GET /settlements/K
    S-->>SP: REJECTED (business answer, after resolve-after)
    Note over SP,S: A rejection is an answer. No retry.
    SP->>DB: tx: outbox(SettlementStatus REJECTED)
    D->>K: publish SettlementStatus
    K->>O: SettlementStatus REJECTED
    O->>DB: tx: SETTLEMENT_SENT → REJECTED (SETTLEMENT_REJECTED)<br/>+ outbox(ReleaseReservation)
    D->>K: publish ReleaseReservation
    K->>B: ReleaseReservation
    B->>DB: tx: R HELD → RELEASED (idempotent) + outbox(ReservationReleased)
```


#### Timeout, park, query finds `SETTLED`


**The scenario this design exists for.** Amount ending in `.77`. Settlement records
the request, then the `POST` hangs past the client timeout.

```mermaid
sequenceDiagram
    autonumber
    participant O as Orchestrator
    participant DB as Postgres
    participant D as Outbox Dispatcher
    participant K as Kafka
    participant SP as Settlement Participant
    participant S as Settlement (mock)
    participant R as Scheduler

    Note over O,DB: State = RESERVED_BALANCE, key K saved,<br/>SettlePayment(K) published
    K->>SP: SettlePayment(K)
    SP->>S: POST K, attempt 1
    S--xSP: timeout (2s)
    Note over SP,S: Backoff + jitter. Same key K.
    SP->>S: POST K, attempt 2
    S--xSP: timeout
    SP->>S: POST K, attempt 3
    S--xSP: timeout

    rect rgb(255, 243, 205)
        Note over SP,S: Retries exhausted. Outcome UNKNOWN,<br/>settlement may well have K. DO NOT COMPENSATE.
        SP->>DB: tx: outbox(SettlementOutcomeUnknown)
        D->>K: publish SettlementOutcomeUnknown
        K->>O: SettlementOutcomeUnknown
        O->>DB: tx: RESERVED_BALANCE → SETTLEMENT_UNKNOWN<br/>next_attempt_at = now, reservation stays HELD
    end

    Note over S: Settlement recorded K on the first POST,<br/>and resolve-after has passed by now

    R->>DB: tx: claim due saga (SKIP LOCKED), push lease
    R->>O: followUp(saga)
    O->>DB: tx: outbox(QuerySettlement(K))
    D->>K: publish QuerySettlement(K)
    K->>SP: QuerySettlement(K)
    SP->>S: GET /settlements/K
    S-->>SP: SETTLED
    SP->>DB: tx: outbox(SettlementStatus SETTLED)
    D->>K: publish SettlementStatus
    K->>O: SettlementStatus SETTLED

    rect rgb(212, 237, 218)
        Note over O,DB: Truth recovered. Straight to DONE, the late-acceptance<br/>hop is skipped.
        O->>DB: tx: SETTLEMENT_UNKNOWN → DONE + outbox(CaptureReservation)
    end
```

The capture then proceeds exactly as at the end of the happy path. Had the query
returned `REJECTED`, the saga would have moved to `REJECTED`
with a release. Had it returned `IN_FLIGHT`, the saga would have moved to
`SETTLEMENT_SENT` (`SETTLEMENT_ACCEPTED`) and been polled from there. `NEVER_SEEN` is handled in the next two diagrams.


#### `NEVER_SEEN` before the deadline: resend


Amount ending in `.88`, or a saga whose settlement acceptance never arrived.

```mermaid
sequenceDiagram
    autonumber
    participant R as Scheduler
    participant O as Orchestrator
    participant DB as Postgres
    participant D as Outbox Dispatcher
    participant K as Kafka
    participant SP as Settlement Participant
    participant S as Settlement (mock)

    Note over R: Saga parked in SETTLEMENT_UNKNOWN, deadline not reached. Key K.
    R->>O: followUp(saga)
    O->>DB: tx: outbox(QuerySettlement(K))
    D->>K: publish QuerySettlement(K)
    K->>SP: QuerySettlement(K)
    SP->>S: GET /settlements/K
    S-->>SP: NEVER_SEEN
    SP->>DB: tx: outbox(SettlementStatus NEVER_SEEN)
    D->>K: publish SettlementStatus
    K->>O: SettlementStatus NEVER_SEEN
    Note over O,S: Our request was lost on the way.<br/>Retry the payment, do not refund.
    O->>DB: tx: SETTLEMENT_UNKNOWN → RESERVED_BALANCE<br/>+ outbox(SettlePayment(K)), resend count + 1
    Note over O,DB: Same key K. If the lost request surfaces later,<br/>settlement dedupes it.

    D->>K: publish SettlePayment(K)
    K->>SP: SettlePayment(K)
    SP->>S: POST /settlements/K
    S-->>SP: 202 Accepted
    SP->>DB: tx: outbox(SettlementAccepted)
    D->>K: publish SettlementAccepted
    K->>O: SettlementAccepted
    O->>DB: tx: RESERVED_BALANCE → SETTLEMENT_SENT
    Note over O,S: From here it is polled like any accepted payment,<br/>and reaches DONE on SETTLED.
```


#### Give-up deadline reached: fence, then compensate


Reached only when a payment keeps failing to reach settlement for the whole
settlement window. Covered by an integration test with an injected `Clock`,
not by a live demo.

```mermaid
sequenceDiagram
    autonumber
    participant O as Orchestrator
    participant DB as Postgres
    participant D as Outbox Dispatcher
    participant K as Kafka
    participant SP as Settlement Participant
    participant S as Settlement (mock)

    Note over O: Saga waiting, give-up deadline passed. Key K.
    O->>DB: tx: outbox(QuerySettlement(K))
    K->>SP: QuerySettlement(K)
    SP->>S: GET /settlements/K
    S-->>SP: NEVER_SEEN
    SP->>DB: tx: outbox(SettlementStatus NEVER_SEEN)
    K->>O: SettlementStatus NEVER_SEEN
    Note over O,S: Not safe to refund yet. An earlier POST for K may still be<br/>in the outbox, in Kafka, or on the network.
    O->>DB: tx: outbox(CancelSettlement(K))
    D->>K: publish CancelSettlement(K)
    K->>SP: CancelSettlement(K)
    SP->>S: POST /settlements/K/cancel

    alt K never executed
        S-->>SP: CANCELLED, K fenced
        SP->>DB: tx: outbox(SettlementCancelResult CANCELLED)
        K->>O: SettlementCancelResult CANCELLED
        O->>DB: tx: → REJECTED (SETTLEMENT_ABANDONED)<br/>+ outbox(ReleaseReservation)
    else Settlement won the race
        S-->>SP: ALREADY_SETTLED
        SP->>DB: tx: outbox(SettlementCancelResult ALREADY_SETTLED)
        K->>O: SettlementCancelResult ALREADY_SETTLED
        O->>DB: tx: → DONE + outbox(CaptureReservation)
    end

    Note over K,SP: Later, a delayed SettlePayment(K) arrives
    K->>SP: SettlePayment(K)
    SP->>S: POST /settlements/K
    S-->>SP: 202 (repeat POST is idempotent, K stays CANCELLED)
    SP->>DB: tx: outbox(SettlementAccepted)
    Note over O,DB: Saga already terminal. Event is a logged no-op.<br/>A query for K still answers REJECTED.
```


#### Idempotent replay


```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant API
    participant O as Orchestrator
    participant DB as Postgres

    C->>API: POST /payments (Key: K1)
    API->>O: start(K1, body)
    O->>DB: tx: INSERT key K1 → ok, saga W1 + outbox
    API-->>C: 202 { workflowId: W1 }

    Note over C: Timeout, client retries

    C->>API: POST /payments (Key: K1)
    API->>O: start(K1, body)
    O->>DB: tx: INSERT key K1 → UNIQUE VIOLATION, rolled back
    O->>DB: Load saga for K1, compare body hash
    API-->>C: 200 { workflowId: W1 }

    Note over API,DB: Same workflow id. No second saga.<br/>No double charge. Different body → 409.
```

Concurrent duplicates resolve the same way: the unique constraint is the
arbiter, so the race is decided by the database rather than by application
timing.



## 6. Computed vs mocked

The brief asks for this boundary to be surfaced, so it is stated here as a contract.


### Genuinely computed from input

| Datum | How |
|---|---|
| Input normalisation | Strip spaces, dots, hyphens; reject non-digits; length must be 44, 47, or 48 |
| Family detection | Position 1 == `8` ⇒ arrecadação/convênio; otherwise bank título |
| **All verifying digits** | Modulo 10 and modulo 11 per family (section 8) |
| Linha digitável ⇄ barcode conversion | Field reordering per FEBRABAN layout |
| **Amount** | Barcode positions 10–19 (bank título) or 5–15 (arrecadação with an effective amount), in centavos |
| **Due date** (bank título only) | Positions 6–9 date factor + base date |
| Bank code, currency code | Positions 1–3, 4 |

### Mocked

| Datum | Why it cannot be computed | How it is mocked |
|---|---|---|
| **Beneficiário** (name/document) | Not encoded in the barcode. Requires a bank registry (CIP/SPB) lookup. | Deterministic pseudo-data derived from the bank code, so repeated calls are stable |
| **Payer balance** | No real account exists | DB account and reservation tables seeded at startup |
| **Settlement outcome** | No real settlement network | Mock settlement service (`MockSettlementController` and `MockSettlementStore`) driven by magic values (section 3) |

### Deliberately absent

| Datum | Why |
|---|---|
| **Due date for arrecadação** | Arrecadação barcodes genuinely do not carry one. Returned as `dueDate: {"value": null, "source": "NOT_AVAILABLE", "reason": ...}` with an explicit reason, rather than inventing a plausible date. |

> **Design note.** Returning `null` with a reason instead of a fabricated
> date is a deliberate choice. A fabricated date is indistinguishable from a
> computed one, which violates the *hidden mocking* anti-goal.

---


## 7. Mocked services, their contracts and what we assumed

Three things are mocked: the settlement service, the beneficiário registry and the payer balance. Each subsection says why, gives the contract, and lists what the code assumes about the real system.

### Settlement service

**Why it is mocked.** There is no real settlement network to call. The mock is a real HTTP service, the `mock-settlement` module (port 8083 in compose), mounted at `/mock-settlement` (hidden from Swagger), so the client uses real sockets, real read timeouts and real 5xx responses rather than a stubbed method call. Its state lives in its own Postgres database `mocksettlement` (`mock_settlement`, `mock_settlement_probe`), and every operation is its own transaction, so `settle` and `cancel` for the same key are linearizable: both insert with `ON CONFLICT DO NOTHING` and then read the row, and whichever commits first wins. A `POST` stores the request as `IN_FLIGHT` together with the outcome it will resolve to. A `GET` or a cancel first resolves a row once `mock-settlement.resolve-after` (2s) has passed since acceptance.

**Contract.** Three operations, all addressed by the settlement key `K = stl-{sagaId}`. The provider adapter (`HttpSettlementProvider`) uses a 1s connect timeout and a 2s read timeout. A timeout, a connection failure, a 4xx or 5xx, a `POST` that does not answer `202`, or a query or cancel body that does not decode or has no `status` is a transport failure (`SettlementUnavailableException`): it is retried and it counts against the circuit breaker. The client treats any answer to `POST /settlements/{key}` other than `202`, including other 2xx, as unavailable, so it is retried, counts against the circuit breaker, and the saga falls back to a query. The `POST` never carries an outcome. A rejection is a business answer that arrives later, as `REJECTED` from a query, and is never retried.

| Operation | Request | Response | Meaning |
|---|---|---|---|
| `settle` | `POST /mock-settlement/settlements/{key}` with `{"amountCents": 15077}` | `202` with no body, or `503` with no body | I have your request, the outcome is read later. A repeated `POST` for a key settlement already holds, pending, resolved or cancelled, is idempotent and answers `202` again. |
| `query` | `GET /mock-settlement/settlements/{key}` | `200 {"status": ...}` with `SETTLED`, `REJECTED`, `IN_FLIGHT` or `NEVER_SEEN` | What does settlement know about this key right now. `IN_FLIGHT` until `resolve-after` has passed since acceptance, then the final status. A cancelled key is reported as `REJECTED`. |
| `cancel` | `POST /mock-settlement/settlements/{key}/cancel` | `200 {"status": ...}` with `CANCELLED`, `ALREADY_SETTLED`, `ALREADY_REJECTED` or `IN_FLIGHT` | Never execute this key from now on, unless it was already handled. |

`IN_FLIGHT` is what a query answers during the `resolve-after` window, and the saga handles it: polled again in `SETTLEMENT_SENT`, `SETTLEMENT_ACCEPTED` in `SETTLEMENT_UNKNOWN`. The repeated-`POST` rule is what makes every resend safe: Retry re-posting after a timeout (`.77`), the resend after `NEVER_SEEN` (`.88`) and the resend caused by a stale `NEVER_SEEN` reply all end in `SettlementAccepted`. The tests hold a row in `IN_FLIGHT` with no outcome to cover the case where it never resolves.

The `query` call also records that the key was queried, which is what unlocks the `.88` scenario.

**Magic values** (cents of the amount, read only by the mock). The mock hang is 5s by default (`mock-settlement.hang`), longer than the 2s client timeout. Every accepted request resolves after `mock-settlement.resolve-after`, 2s by default.

| Amount ends with | `settle(K)` behaviour in the mock |
|---|---|
| anything else | Records K as `IN_FLIGHT`, answers `202`, resolves to `SETTLED` |
| `.66` | Records K as `IN_FLIGHT`, answers `202`, resolves to `REJECTED` |
| `.77` | Records K and resolves to `SETTLED`, then sleeps past the client timeout before answering. The client sees a timeout while the request was accepted. By the first query `resolve-after` has passed, so the answer is `SETTLED` and the saga goes straight from `SETTLEMENT_UNKNOWN` to `DONE`. |
| `.88` | Until a query for K has been made: answers `503` at once, without recording K. After that, accepts normally. |
| `.99` | Answers `503` on the first two calls for K, then accepts normally. |

The `.77` demo does not pass through the late-acceptance hop (`SETTLEMENT_UNKNOWN` to `SETTLEMENT_SENT`). `TransitionTableTest` and `ReconciliationIT.lateAcceptanceInUnknownMovesToSent` cover it.

**Assumptions.** The saga is correct against a settlement provider that meets these requirements. Each is a requirement a real provider would have to satisfy.

- It accepts a client-minted idempotency key (our settlement key `stl-{sagaId}`) on `settle`, acknowledges it with `202`, and executes each key at most once, however many times it is sent. A repeated request for a known key is acknowledged again.
- It offers query by that key, and the answer is durable and authoritative. `NEVER_SEEN` means no request with that key has reached it so far.
- It offers cancel by key, atomic with `settle` for the same key, and a cancelled key is rejected forever.
- A business rejection is an explicit answer to a query, distinguishable from a transport failure (timeout or 5xx).
- It retains key records for at least the settlement window (30 minutes).
- Settlement is all-or-nothing per key. There are no partial amounts.

**If a real provider lacks one of these.** Without query we cannot reconcile, and parked sagas need manual resolution. Without cancel we can never safely refund after the deadline. Without an idempotency key, retries risk paying twice.

### Beneficiário registry

**Why it is mocked.** The beneficiário (name and document) is not encoded in a barcode. Resolving it needs a registry lookup (CIP/SPB), and no such system is available.

**Contract.** In-process, `MockBeneficiarioRegistry implements BeneficiarioRegistry`:

```java
Beneficiario resolve(ParsedBoleto boleto);   // record Beneficiario(String name, String document)
```

The inquiry response marks the result with `"source": "MOCKED"` and masks the document to its last four digits.

**Assumptions.** In reality this is a CIP/SPB lookup. The mock returns deterministic pseudo-data derived from the bank code (bank título) or the segment (arrecadação), so repeated calls are stable and none of it is real. The failure modes of a real registry (unavailable, boleto not registered) are not modelled.

### Payer balance

**Why it is mocked.** No real account system exists. The balance context owns two tables in its own database, `account` and `reservation`, seeded by Flyway with `ACC-001` and `ACC-002`.

**Contract.** Reserve, capture and release per saga, applied by the balance context (`ReserveBalance`, `CaptureReservation`, `ReleaseReservation`):

| Operation | Effect |
|---|---|
| Reserve | Debits the amount from the account and creates a `HELD` reservation, unique per saga id. A duplicate command re-emits `BalanceReserved` for the existing reservation. If the balance is too low, records a `DECLINED` row (no funds move) and emits `InsufficientFunds`. A duplicate of a declined command emits `InsufficientFunds` again without touching the balance, even if the balance rose in between. |
| Capture | `HELD` to `CAPTURED`. The money stays debited. Idempotent. |
| Release | `HELD` to `RELEASED`, crediting the account back. Idempotent. |

A reservation ends in exactly one of `CAPTURED` or `RELEASED`, and one cannot be moved to the other.

**Assumptions.** Single currency (BRL). No overdraft (`balance_cents >= 0` is a table constraint). The available balance is the stored balance, because holds are debited at reservation time. The seeded accounts are the only ones.

### Infrastructure assumptions

- Kafka gives at-least-once delivery and per-key ordering. Every consumer is idempotent.
- Postgres is the single source of truth, and its transactions are what make state change and outbox row atomic.
- The clock is trusted. Deadline arithmetic (give-up deadline, backoff, accept timeout) uses one injected `java.time.Clock`, and SQL receives `now` as a parameter.


## 8. Boleto validation

### Summary

Input is normalised (spaces, dots and hyphens stripped, non-digits rejected, length must be 44, 47 or 48). A first digit of `8` means arrecadação, which must be 44 or 48 digits; anything else is a bank título, which must be 44 or 47 digits.

**Bank título (47-digit linha digitável or 44-digit barcode).** The three fields of the linha carry modulo 10 digits. The general DV at barcode position 5 is modulo 11 over the other 43 positions, with remainders 0, 1 and 10 giving DV 1. Position 4 must be `9` (BRL). Amount is positions 10 to 19 in centavos. Due date is the factor in positions 6 to 9 added to a base date. The factor restarted on 2025-02-22 (factor 1000), so two bases are candidates, 1997-10-07 and 2022-05-29, and `DueDates` picks the date closer to today. Factor `0` means no due date.

**Arrecadação (48-digit linha digitável or 44-digit barcode).** The third digit selects the algorithm for the block DVs and the general DV at position 4: `6` and `7` use modulo 10, `8` and `9` use modulo 11 (remainders 0 and 1 give DV 0, remainder 10 gives DV 1). `6` and `8` mean the value field is an effective amount, `7` and `9` mean a reference quantity. Any other value is rejected. No due date is extracted, and the inquiry says so with `source: NOT_AVAILABLE` and a reason instead of inventing one.

### Rejections

Malformed input is rejected with HTTP 422 and a Problem Details body (`application/problem+json`) whose `reason` property is one of the codes below. Reason codes are enumerated, never free text.

| `BoletoReason` | HTTP | Raised when |
|---|---|---|
| `NON_NUMERIC` | 422 | Characters other than digits remain after stripping spaces, dots and hyphens |
| `INVALID_LENGTH` | 422 | Length is not 44, 47 or 48, or does not match the family (48 digits not starting with `8`, 47 digits starting with `8`) |
| `INVALID_DV_FIELD_1`, `INVALID_DV_FIELD_2`, `INVALID_DV_FIELD_3` | 422 | Modulo 10 DV of field 1, 2 or 3 of a 47-digit linha is wrong |
| `UNSUPPORTED_CURRENCY` | 422 | Bank título currency code (position 4) is not `9` |
| `INVALID_DV_GENERAL` | 422 | General DV is wrong (either family) |
| `INVALID_VALUE_IDENTIFIER` | 422 | Arrecadação third digit is not 6, 7, 8 or 9 |
| `INVALID_DV_BLOCK_1` to `INVALID_DV_BLOCK_4` | 422 | DV of block 1 to 4 of a 48-digit arrecadação linha is wrong |

Payment issuance and the other endpoints can additionally return these errors (`ApiError`), with the same Problem Details shape:

| `ApiError` | HTTP | Raised when |
|---|---|---|
| `MISSING_IDEMPOTENCY_KEY` | 400 | `POST /payments` without a non-blank `Idempotency-Key` |
| `IDEMPOTENCY_KEY_REUSED` | 409 | Same key with a different request body |
| `UNKNOWN_ACCOUNT` | 422 | `payerAccountId` does not exist |
| `BALANCE_UNAVAILABLE` | 503 | Balance service unreachable, timed out or failing. Nothing is stored, so the same request can be sent again. |
| `ZERO_AMOUNT` | 422 | Valid boleto with amount zero |
| `AMOUNT_NOT_MONETARY` | 422 | Arrecadação with third digit 7 or 9 (reference quantity). Inquiry still returns it, with the amount marked `NOT_AVAILABLE`. |
| `WORKFLOW_NOT_FOUND` | 404 | `GET /payments/status` for an id with no saga |
| `INVALID_WORKFLOW_ID` | 400 | `workflowId` is not a UUID |
| `MISSING_PARAMETER` | 400 | A required query parameter is missing (for example `code`) |
| `MISSING_HEADER` | 400 | A required header other than the idempotency key is missing |
| `INVALID_REQUEST_BODY` | 400 | Body is missing, unreadable or has a blank field, or `payerAccountId` is not 1 to 64 letters, digits or hyphens |
| `INVALID_REQUEST` | 400 (or the framework's 4xx) | Any other malformed request, for example a parameter of the wrong type |
| `NOT_FOUND` | 404 | No endpoint at that path |
| `METHOD_NOT_ALLOWED` | 405 | HTTP method not supported by the endpoint. The `Allow` header lists the supported ones. |
| `NOT_ACCEPTABLE` | 406 | The `Accept` header asks for a representation the endpoint cannot produce |
| `UNSUPPORTED_MEDIA_TYPE` | 415 | Request body with a `Content-Type` the endpoint does not accept |
| `INTERNAL_ERROR` | 500 | Unexpected server error. The body carries no exception message or stack trace; the details go to the log. |

A saga can also end `REJECTED` with one of these reasons: `INVALID_BARCODE`, `VALIDATION_ABANDONED`, `INSUFFICIENT_FUNDS`, `SETTLEMENT_REJECTED`, `SETTLEMENT_ABANDONED`.

### Verification sources

The modulo 11 remainder conventions and the date-factor rollover are the two places where correct-looking implementations are most often subtly wrong, so the validator was checked against published documents, and the unit tests are seeded with samples taken from them (`RealBoletoSamples`) rather than with self-generated fixtures.

- FEBRABAN arrecadação layout, version 7: [PDF](https://cmsarquivos.febraban.org.br/Arquivos/documentos/PDF/Layout%20-%20C%C3%B3digo%20de%20Barras%20-%20Vers%C3%A3o%207%20-%2001_03_2023_mn.pdf). Modulo 10 (weights 2 and 1 from the right, DAC is 10 minus the remainder, remainder 0 gives 0), modulo 11 (weights 2 to 9 from the right, remainders 0 and 1 give 0, remainder 10 gives 1), DAC over 43 positions at barcode position 4, third digit 6 or 7 for modulo 10 and 8 or 9 for modulo 11, linha as groups of 11 digits plus a DV, and the worked modulo 11 example (sum 705, remainder 1, DAC 0).
- Itaú CNAB 240 layout: [PDF](https://download.itau.com.br/bankline/cobranca_cnab240.pdf). Bank título general DV modulo 11 over 43 digits with weights 2 to 9 and remainders 0, 1, 10 and 11 giving 1, field DVs modulo 10, factor base 1997-10-07 with 9999 on 2025-02-21, and a full sample linha (R$ 123.45, due 2002-05-01).
- Caixa SIGCB barcode spec: [PDF](https://www.caixa.gov.br/Downloads/cobranca-caixa/ESP_COD_BARRAS_SIGCB_COBRANCA_CAIXA.pdf). Modulo 11 general DV, factor rollover (2025-02-22 is factor 1000, 9999 is 2025-02-21), and a full sample linha (R$ 321.12, due 2006-08-23).
- Banco Inter CNAB 400 manual: [PDF](https://s3.sa-east-1.amazonaws.com/static.bancointer.com.br/openbanking/cnab/manual/manual.pdf). Remainders 0, 1 and 10 give DV 1, and the factor cycle restarts on 2025-02-22 at 1000.
- Celcoin developer docs: [bill payments](https://developers.celcoin.com.br/docs/pagamento-de-contas-1). A Santander (033) bank título sample with amount 202.71 and due date 2022-02-20. This is provider documentation, not the bank's own layout.
- Efí developer docs: [bill payments](https://dev.efipay.com.br/en/docs/api-pagamento-de-contas/pagamentos/). An arrecadação (tributo) sample with third digit 6 and amount 4700 centavos.
- Tesouro GRU specification: segment 5 uses a modulo 11 general DV. It has no numeric example.
- boletobancario-codigodebarras.com (third party): the only source found that states the new base date 2022-05-29. It checks out arithmetically (2022-05-29 plus 1000 days is 2025-02-22), and the first-party documents above agree on the rollover date.

**Limits of this verification.** No full real arrecadação linha with third digit 8 or 9 (modulo 11 family) was found in any published document. That family is therefore verified against the FEBRABAN layout's own worked DV example (`mod11Arrecadacao_matchesFebrabanWorkedExample`) plus unit tests of the remainder rules (`mod11Arrecadacao_mapsRemainders0And1To0`, `mod11Arrecadacao_mapsRemainder10To1`) and a parser test built on a generated code (`arrecadacaoWithThirdDigit8TakesTheMod11Path`). The modulo 10 arrecadação family has one real sample (Efí) and the bank título family has three (Itaú, Caixa, Santander via Celcoin). The demo boletos in section 3 are generated with a test factory; they exercise the system but do not count as verification of the validator.


## 9. Idempotency

Three distinct layers, often conflated.

1. **`Idempotency-Key` header.** A unique constraint on the key. A replay returns the original workflow id without creating a second saga (`202` on creation, `200` on replay). The key is scoped to the key alone and the stored record keeps a hash of the request body, so the same key with a different body is a client error (`409`, `IDEMPOTENCY_KEY_REUSED`). A replay that arrives while the first request is still in flight resolves on the unique constraint and reads the existing saga. Keys are retained indefinitely in this exercise.
2. **Idempotent consumers.** Every Kafka message can arrive more than once. The orchestrator absorbs duplicates through its state guard: an event for a saga in a state that does not accept it is a logged no-op, and `DONE` and `REJECTED` absorb everything. Participants dedupe on their own: a reservation is unique per saga id, so a duplicate `ReserveBalance` re-emits the original answer rather than deciding again. After a hold it re-emits `BalanceReserved` without holding funds twice. After a decline (recorded as a `DECLINED` row) it re-emits `InsufficientFunds`, so a balance that rose in between cannot produce a hold that the already `REJECTED` saga would never capture or release. A duplicate `CaptureReservation` or `ReleaseReservation` moves no money and re-emits `ReservationCaptured` or `ReservationReleased`, so a resend from the scheduler always gets its answer. The orchestrator records the first of those and ignores the rest. A duplicate `SettlePayment` reuses the same key, which settlement dedupes.
3. **Idempotent compensation.** Release is reachable from the Kafka path and from reconciliation. It is keyed on the reservation id and guarded so a double release cannot double-credit.

**Reservation lifecycle.** A reservation is `HELD`, then exactly one of `CAPTURED` or `RELEASED`, and every terminal saga lands on one:

| Saga outcome | Reservation |
|---|---|
| `DONE` | **Captured**: debited for real, reservation closed |
| `REJECTED` after reservation | **Released**: funds returned |
| `REJECTED` before reservation | No funds were held, nothing to do. An `INSUFFICIENT_FUNDS` decline leaves a `DECLINED` row that capture and release ignore. |

Capture and release are both keyed on the reservation id and idempotent, and a reservation already in a terminal state cannot be moved to the other one. The orchestrator's absorbing terminal states already mean only one of the two commands is issued for a saga. The reservation guard is defence in depth against a saga that is both captured and released.

Barcodes are logged only as `****{last4}`, through one masking utility (`Masking.barcode`). Logs are JSON and carry the saga id as a correlation field.


## 10. Testing

```bash
./mvnw verify          # unit tests (surefire) + integration tests (failsafe, needs Docker)
./mvnw test            # unit tests only
```

Integration tests use Testcontainers (Postgres 16, Kafka 3.7). No test uses `Thread.sleep` in an assertion: they wait with Awaitility, and time is moved through an injected `MutableClock`. Failure injection (settlement unreachable, dispatcher paused) is a runtime toggle on a bean.

### Tests per module

| Module | Unit tests | Integration tests |
|---|---|---|
| `shared` | 22 | none |
| `payment` | 78 | `PaymentServiceIT` |
| `balance` | none | `BalanceServiceIT` |
| `settlement` | 26 | `SettlementServiceIT` |
| `mock-settlement` | none | `MockSettlementServiceIT` |
| `all-in-one` | 12 (including `ArchitectureTest` and `ReadmeTest`) | 125 |

Each `*ServiceIT` proves that the service starts alone, is healthy and applies exactly its own migrations. Behaviour is tested in `all-in-one`, where all four contexts share one JVM, one Spring context, one database and one broker (each test creates its own account). The test classes named below live there unless they are in a unit test list above. `./mvnw verify` from the root runs everything, and `./mvnw -pl all-in-one -am test -Dtest=ReadmeTest -Dsurefire.failIfNoSpecifiedTests=false` runs only the README checks.

### Architecture and use-case tests

| Test | What it checks |
|---|---|
| `ArchitectureTest` | Domain packages depend only on the JDK and `shared.domain`. Application packages use no adapter technology (Spring web, JDBC and Kafka, Jackson, Resilience4j) and never reference an `adapter` or `config` package of any context. Inbound adapters call use cases only through `port/in` and never touch `port/out`, services or outbound adapters. Only `config` sees `application/service`. Contexts meet only through an outbound adapter calling another context's `port/in`. Every class lives in a ports and adapters package. Nothing outside `mockprovider` depends on it. No cycles between contexts. It runs in `all-in-one`, the only place every module is on one classpath. |
| `StartPaymentServiceTest` | `StartPayment` runs against in-memory fakes with no Spring context: an unknown account is rejected before any saga exists, a replay with the same body returns the original workflow, reuse with a different body is rejected, a reference-quantity boleto is rejected. |
| `StartPaymentIT` | The saga row and the outbox row commit in one transaction (`sagaAndOutboxCommitTogether`). |
| `PaymentRejectionMappingTest` | Every `PaymentRejection` maps to the original HTTP status and reason. |

### Required cases

| # | Required case | Covered by |
|---|---|---|
| 1 | Valid and invalid barcodes, both families, including DV off by one | `BoletoParserTest` (`realBankTitulosParseToSourceValues`, `realArrecadacaoMod10AndMod11Parse`, `rejectsEachFieldDvOffByOne`, `rejectsGeneralDvOffByOne`, `rejectsEachArrecadacaoBlockDvOffByOne`, `rejectsArrecadacaoGeneralDvOffByOne`), `CheckDigitsTest`, `DueDatesTest`, `BoletoControllerTest`, `PaymentApiIT.invalidBoletoReturns422WithReason` |
| 2 | Every legal transition, and rejection of every illegal one | `TransitionTableTest` (`legalTransition`, `everyOtherPairIsIllegal`, `terminalStatesAbsorbEverything`), `SagaFlowToSettlementIT.lateEventOnTerminalSagaIsNoOp` |
| 3 | Compensation fires on rejection and does not fire on timeout | `SagaEndToEndIT.amount66RejectsAndReleases`, `SagaEndToEndIT.amount77ParksThenReconcilesToDoneWithoutReleasing`, `TransitionTableTest.timeoutNeverCompensates`, `SettlePaymentServiceTest.timeoutsRetryThreeTimesThenReportUnknown` |
| 4 | Concurrent duplicate idempotency keys give one saga | `PaymentApiIT.concurrentIdenticalRequestsCreateExactlyOneSaga`, `replaySameKeySameBodyReturns200SameWorkflow`, `replaySameKeyDifferentBodyReturns409` |
| 5 | Parked saga reconciles to `DONE`, to `REJECTED`, and moves to `SETTLEMENT_SENT` on `IN_FLIGHT`. An unaccepted `SettlePayment` times out to `SETTLEMENT_UNKNOWN` | `ReconciliationIT` (`parked77ReconcilesToDoneAndCaptures`, `queryRejectedMovesToRejectedAndReleases`, `lateAcceptanceInUnknownMovesToSent`, `missingAcceptanceTimesOutToUnknown`), `SagaOrchestratorIT` (`inFlightInUnknownMovesToSent`, `followUpTimesOutReservedBalance`) |
| 6 | Double compensation does not double-credit | `BalanceIT` (`duplicateReleaseCreditsOnceAndRepeatsTheAnswer`, `duplicateCaptureRepeatsTheAnswer`, `capturedReservationCannotBeReleased`, `releasedReservationCannotBeCaptured`), `ReconciliationIT.doubleCompensationDoesNotDoubleCredit` |
| 7 | Duplicate `ReserveBalance` and `SettlePayment` hold funds and settle once | `BalanceIT.duplicateReserveHoldsFundsOnce`, `MockSettlementIT` (`repeatPostOnKnownKeyIsAccepted`, `amount66OnSettledKeyReturnsSettled`) |
| 8 | `NEVER_SEEN` before the deadline resends with the same key and reaches `DONE`. A late copy of the original request settles nothing twice | `ReconciliationIT` (`amount88NeverSeenResendsSameKeyAndReachesDone`, `resendSkippedWhileSettlePaymentStillUnsent`), `MockSettlementIT` (`amount88RefusesUntilQueried`, `repeatPostOnKnownKeyIsAccepted`) |
| 9 | Past the deadline, `NEVER_SEEN`, `cancel`, `REJECTED` with release, and a delayed `settle(K)` cannot pay because K stays cancelled | `ReconciliationIT` (`pastDeadlineNeverSeenCancelsAndReleases`, `delayedSettleAfterCancelIsRejectedAndSagaStaysRejected`), `MockSettlementIT.cancelOfUnknownKeyFencesLaterSettle` |
| 10 | Past the deadline with settlement unreachable, the saga stays parked and funds stay held | `ReconciliationIT.pastDeadlineUnreachableStaysParkedWithFundsHeld` |
| 11 | A lost `ValidateBarcode`/`ReserveBalance` or its reply is resent after the step timeout, and funds are held once | `EarlyStepRecoveryIT` |
| 12 | A lost capture or release, or its reply, is resent until balance confirms | `ReservationFollowUpIT` |

### Other layers

| Layer | Covered by |
|---|---|
| End-to-end saga over real Kafka and Postgres | `SagaEndToEndIT` (`happyPathReachesDoneAndCaptures`, `amount66RejectsAndReleases`, `amount77ParksThenReconcilesToDoneWithoutReleasing`, `amount99RetriesAndReachesDone`), `SagaFlowToSettlementIT` |
| Outbox failure: broker down then up, rows in order, none lost | `OutboxDispatcherIT` (`brokerOutageThenRecoveryLosesNothing`, `rowsOfOneSagaArePublishedInOrder`, `failedHeadRowBlocksOnlyItsOwnSaga`, `rowBecomesFailedAfterMaxAttempts`, `retriableFailurePastMaxAttemptsStaysPending`, `rolledBackTransactionPublishesNothing`), `OutboxDispatcherTest` |
| Retry and circuit breaker | `SettlePaymentServiceTest` (`transientFailureThenAcceptPublishesAccepted`, `openCircuitReportsUnknownWithoutCalling`), `SettlementFollowUpServiceTest` (`queryUnavailablePublishesUnreachable`, `cancelUnavailablePublishesUnreachable`) |
| Mock settlement contract and magic values | `MockSettlementIT` |
| Dead-letter topic | `SagaFlowToSettlementIT.undecodableMessageGoesToDlq`, `MessageCodecTest`, `KafkaConfigTest` (transient database failures retry without a time limit) |
| Reservation lifecycle, insufficient funds | `BalanceIT`, `BalanceCommandListenerIT` (`reservesOnlyOnTheReserveCommand`, `reservesExactlyOnceOnTheHappyPath`), `SagaFlowToSettlementIT.insufficientFundsRejectsWithoutReservation` |
| Status endpoint: history, deadline, attempts, resend count | `PaymentApiIT.statusShowsHistoryAndDeadline`, `ReconciliationIT.statusShowsAttemptsResendCountAndDeadline` |
| No PII in logs | `MaskingTest`, `SagaEndToEndIT.logsNeverContainTheFullBarcode`, `BoletoControllerTest.responseNeverExposesFullBarcode` |
| OpenAPI | `OpenApiIT.documentsTheThreeEndpoints` |
| Demo boletos parse to their magic amounts | `DemoBoletosTest` |
| Context starts against real Postgres and Kafka | `ApplicationContextIT` (all four contexts together), `*ServiceIT` (each service alone) |

The give-up deadline (30 minutes) is not reachable in a live demo, so cases 9 and 10 move the injected clock.


## 11. Not built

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
- **Real settlement and registry providers.** They have to meet the assumptions in section 7, and the registry would need real failure handling.

