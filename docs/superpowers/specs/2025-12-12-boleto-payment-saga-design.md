# Boleto Payment SAGA — Design

**Date:** 2025-12-12 (revised 2026-12-13)
**Status:** Draft for approval
**Context:** Technical interview exercise. Backend-only.

---

## 1. Intent and why

Build a backend that inquires Brazilian *boleto* documents and executes
payments for them through an orchestrated, event-driven SAGA.

The exercise is evaluated on **distributed-systems reasoning**, not on CRUD
mechanics. The centre of gravity is therefore one specific problem:

> A settlement call that times out is **not** a settlement that failed.
> Treating it as failure causes premature compensation, which in a payments
> system means releasing money that was in fact already captured.

Every significant decision below is downstream of that sentence. A second,
equally hard constraint sits next to it: **the reviewer will run this by
hand.** Not just `./mvnw test` — they will `docker compose up`, call
endpoints, and watch the saga move. Code that only proves itself through a
green test suite does not satisfy this exercise.

### What success looks like

A reviewer can, in one sitting, with no prior setup beyond Docker:

1. Bring the stack up with a single command.
2. Inquire a boleto and see **genuinely parsed** data come back.
3. Pay it and watch the saga reach `DONE`.
4. Trigger a settlement timeout, watch the saga **refuse to compensate**,
   park in `SETTLEMENT_UNKNOWN`, and then self-heal to its true terminal
   state once reconciliation resolves it.

Step 4 is the artifact. Everything else is the scaffolding that makes it
legible.

---

## 2. Goals, non-goals, anti-goals

### Goals

- Three REST endpoints: boleto inquiry, payment issuance, payment status.
- Correct DV validation for **both** Brazilian boleto families.
- Orchestrated SAGA over **real Kafka**, with persisted state.
- Every state change and the message it causes commit atomically
  (transactional outbox), for the orchestrator **and** the participants.
- Timeouts never cause compensation. Ambiguity is parked, then resolved.
- Idempotent payment issuance via an `Idempotency-Key` header.
- Structured step-by-step logging with **no PII or full document numbers**.
- OpenAPI/Swagger documentation.
- Tests: valid/invalid input, transitions, compensation, concurrency,
  failure and timeout handling.
- An explicit, documented line between **computed** and **mocked** data.
- Diagrams that match the running system exactly. They are the primary
  documentation for the reviewer.

### Non-goals

- Authentication, authorization, multi-tenancy.
- A real banking integration, or a real ledger with double-entry accounting.
- A UI of any kind.
- Horizontal-scale tuning, partition-count optimisation, Kafka ops concerns.
- Production-grade secret management.

### Anti-goals

Things that would make this a failure *even if it worked*:

- **A framework showcase.** If a reviewer spends their attention
  understanding Spring Statemachine instead of the saga design, the
  exercise has failed at its stated purpose.
- **Hidden mocking.** Returning a plausible-but-invented due date that
  looks computed. The mocked/computed boundary must be impossible to
  misread.
- **A green test suite that does not run.** A stack that fails on cold
  `docker compose up` fails the exercise regardless of test coverage.
- **Compensation on ambiguity.** The single technical error this design
  exists to avoid.
- **Diagrams that drift from the code.** A diagram that shows a direct call
  where the code goes through Kafka misleads the reviewer about the very
  property being evaluated.

---

## 3. Constraints

| Constraint | Source | Consequence |
|---|---|---|
| Java + Spring Boot, RESTful | Given | Spring Boot 3.x, Java 21 |
| Event-driven SAGA | Given | Kafka as transport, not in-process events |
| Reviewer runs it live | Decided | Docker Compose, healthchecks, cold-start must work |
| `Idempotency-Key` header | Given | Dedupe at the issuance boundary |
| No Maven/Gradle on PATH | Observed on dev machine | Commit the Maven wrapper (`mvnw`) |
| Java 21 (Corretto) present | Observed | Target 21; records, sealed types, pattern matching |
| Docker 29 + Compose v2 present | Observed | Compose + Testcontainers both viable |

---

## 4. Approaches considered

Three ways to build the saga engine were weighed.

### A. Hand-rolled state machine across Kafka consumers

Transition logic lives in each consumer; state in Postgres.

- **For:** no framework; every line is yours and legible.
- **Against:** transition logic smears across consumers. No single place
  answers "what are the legal transitions?" Idempotent replay must be
  re-solved in each consumer.

### B. Spring Statemachine

Declare states, events, guards and actions configurationally.

- **For:** declarative; a real framework for exactly this shape of problem.
- **Against:** its persistence story is awkward, it fights idempotent
  replay, and debugging a stuck machine requires framework internals.
  Directly triggers the *framework showcase* anti-goal.

### C. Orchestrator with a persisted transition table — **CHOSEN**

A single `SagaOrchestrator` owns **all** state transitions. Participants
(validation, balance, settlement) are independent Kafka consumers that
perform work and report results back. Legal transitions live in one place.
Every message is published through a transactional outbox.

- **For:** this is the textbook *orchestrated* SAGA the brief asks for. The
  **single-writer property** is the key benefit — because exactly one
  component mutates saga state, idempotency and concurrency are solved once,
  centrally, rather than per-consumer. The reconciliation job becomes a
  second *caller* of the same transition function rather than a parallel
  implementation of it.
- **Against:** more deliberate wiring than (A) at the very start.

**Decision: C.** It answers "where does this saga live?" with one class,
keeps participants independently testable, and makes the reconciliation
path structurally incapable of diverging from the inline path.

### Transport: real Kafka in Compose

An in-process event bus with an outbox was considered and **rejected by the
user**: the reviewer will exercise the system live, and a real broker with
real partitions, consumer groups and offsets is a materially stronger
artifact than a claim that the transport is swappable.

Accepted cost: cold-start ordering must be engineered (§13), not assumed.

### Storage: Postgres

Chosen over H2 once Compose was committed to. Gives real
`SELECT … FOR UPDATE SKIP LOCKED`, which serves both the concurrency
requirement and the reconciliation job's locking with honest semantics
rather than an H2 approximation.

---

## 5. Domain: what is computed and what is mocked

This section exists because the brief explicitly asks for the boundary to be
surfaced. It is reproduced verbatim in the README.

### Genuinely computed from input

| Datum | How |
|---|---|
| Input normalisation | Strip spaces, dots, hyphens; reject non-digits; length must be 44, 47, or 48 |
| Family detection | Position 1 == `8` ⇒ arrecadação/convênio; otherwise bank título |
| **All verifying digits** | Modulo 10 and modulo 11 per family (§6) |
| Linha digitável ⇄ barcode conversion | Field reordering per FEBRABAN layout |
| **Amount** | Barcode positions 10–19, in centavos |
| **Due date** (bank título only) | Positions 6–9 date factor + base date |
| Bank code, currency code | Positions 1–3, 4 |

### Mocked

| Datum | Why it cannot be computed | How it is mocked |
|---|---|---|
| **Beneficiário** (name/document) | Not encoded in the barcode. Requires a bank registry (CIP/SPB) lookup. | Deterministic pseudo-data derived from the bank code, so repeated calls are stable |
| **Payer balance** | No real account exists | DB ledger seeded at startup |
| **Settlement outcome** | No real settlement network | `MockSettlementService` driven by magic values (§8) |

### Deliberately absent

| Datum | Why |
|---|---|
| **Due date for arrecadação** | Arrecadação barcodes genuinely do not carry one. Returned as `null` with `dueDateAvailable: false` and an explicit reason, rather than inventing a plausible date. |

> **Design note.** Returning `null` with a reason instead of a fabricated
> date is a deliberate choice. A fabricated date is indistinguishable from a
> computed one, which violates the *hidden mocking* anti-goal.

---

## 6. Boleto validation

### Family 1 — Bank título (47-digit linha digitável)

44-digit barcode layout:

| Positions | Content |
|---|---|
| 1–3 | Bank code |
| 4 | Currency code (`9` = BRL) |
| 5 | **General DV (modulo 11)** |
| 6–9 | Due-date factor |
| 10–19 | Amount in centavos |
| 20–44 | Free field (bank-specific) |

The 47-digit linha digitável restructures this into three fields each
carrying its own **modulo 10** DV, plus the general DV and the factor/amount
tail.

Validation performed:

1. Three field DVs, modulo 10.
2. General DV, modulo 11 — computed over the barcode **excluding** position
   5 itself.

**Due date:** `baseDate + factor days`. The base date is `1997-10-07`.
Factor rolled over after reaching 9999; implementations handle this with a
documented rollover rule.

> **⚠ Implementer verification point.** The factor-9999 rollover and the
> modulo-11 DV remainder conventions (`0`/`1`/`10` → DV `1`) must be checked
> against current FEBRABAN layout documentation before the DV routines are
> considered final. These are the two places where correct-looking
> implementations are most often subtly wrong. Unit tests must be seeded
> with real boleto samples, not self-generated ones — a self-generated
> fixture validates the implementation against itself and proves nothing.

### Family 2 — Arrecadação / convênio (48-digit linha digitável)

Identified by position 1 == `8`. Barcode layout:

| Positions | Content |
|---|---|
| 1 | Product identifier (`8`) |
| 2 | Segment identifier |
| 3 | **Value/DV convention identifier** |
| 4 | General DV |
| 5–15 | Value |
| 16–44 | Company/convênio identifier + free field |

The linha digitável is four blocks of 12 digits, each block carrying its own
trailing DV.

**The distinguishing rule:** position 3 selects the DV algorithm.

| Position 3 | Algorithm |
|---|---|
| `6`, `7` | **Modulo 10** |
| `8`, `9` | **Modulo 11** |

Values `6`/`8` indicate an effective value; `7`/`9` indicate a reference
quantity. This selector is the single most commonly missed detail in
arrecadação implementations and is called out here for that reason.

**No due date is extracted** — see §5.

### Rejection

Malformed input is rejected at the boundary with HTTP 422 and a machine-readable
reason code (`INVALID_LENGTH`, `NON_NUMERIC`, `INVALID_DV_FIELD_1`,
`INVALID_DV_GENERAL`, …). Reason codes are enumerated, never free text.

Payment issuance additionally rejects, with 422, boletos that cannot be
paid even though they are valid: amount zero (`ZERO_AMOUNT`) and arrecadação
with position 3 = `7`/`9`, whose value field is a reference quantity rather
than money (`AMOUNT_NOT_MONETARY`). Inquiry still returns them, with the
amount marked `NOT_AVAILABLE` and a reason in the second case.

---

## 7. The SAGA

### Components and who does what

| Component | Does | Never does |
|---|---|---|
| **Orchestrator** | Owns the transition function. Writes saga state, transition history, the settlement key, and outbox rows (commands). | Calls external services. All its I/O is Postgres. |
| **Validation Participant** | Re-validates the barcode, reports the result. | Touches saga state. |
| **Balance Participant** | Reserves, captures and releases funds. | Touches saga state. |
| **Settlement Participant** | Calls the settlement service with retry and circuit breaker, reports one of three outcomes. | Decides what an outcome means for the saga. |
| **Reconciliation Job** | Resolves parked and stale sagas by asking settlement, then calls the orchestrator's transition function. | Writes saga state itself. |
| **Outbox Dispatcher** | Publishes committed outbox rows to Kafka. | Knows anything about sagas. |

The REST API starts a saga by calling the orchestrator's `start` function
in-process. It does not insert the saga row itself, so the single-writer
property holds from the very first state.

**Why settlement is a participant, not an orchestrator call.** A settlement
call can take ~8s with retries (§13). Inside the orchestrator it would hold
the orchestrator's Kafka partitions, stalling validation and balance steps of
unrelated sagas. As a participant on its own topic, its slowness is isolated,
retry and circuit breaker sit next to the call they protect, and the
orchestrator stays a pure state machine over Postgres.

### Commands and events

| Message | Kind | Topic | Producer → Consumer |
|---|---|---|---|
| `ValidateBarcode` | command | `payment.commands` | Orchestrator → Validation |
| `ReserveBalance` | command | `payment.commands` | Orchestrator → Balance |
| `CaptureReservation` | command | `payment.commands` | Orchestrator → Balance |
| `ReleaseReservation` | command | `payment.commands` | Orchestrator → Balance |
| `SettlePayment` | command | `settlement.commands` | Orchestrator → Settlement |
| `BarcodeValidated` / `BarcodeInvalid` | event | `payment.events` | Validation → Orchestrator |
| `BalanceReserved` / `InsufficientFunds` | event | `payment.events` | Balance → Orchestrator |
| `SettlementConfirmed` / `SettlementRejected` / `SettlementOutcomeUnknown` | event | `payment.events` | Settlement → Orchestrator |
| `ReservationCaptured` / `ReservationReleased` | event | `payment.events` | Balance → Orchestrator (recorded in history only) |

### States

| State | Meaning | Terminal |
|---|---|---|
| `RECEIVED` | Request accepted, saga created | no |
| `VALIDATED` | Barcode valid | no |
| `RESERVED_BALANCE` | Funds held | no |
| `SETTLEMENT_SENT` | Settlement key saved, `SettlePayment` committed to the outbox | no |
| `DONE` | Settled. `CaptureReservation` committed to the outbox | **yes** |
| `REJECTED` | Failed. If funds were held, `ReleaseReservation` committed to the outbox | **yes** |
| `SETTLEMENT_UNKNOWN` | **Outcome genuinely unknown** | no — parked |

`SETTLEMENT_UNKNOWN` is the state this design exists to make possible. It is
not an error state. It is an honest one.

`DONE` and `REJECTED` are written together with the capture or release
command, in one transaction. Delivery of that command is guaranteed by the
outbox and the balance participant applies it idempotently, so the
reservation always reaches its matching end state. Capture and release are
bookkeeping on our own ledger and have no business failure mode. The status
endpoint reports the reservation state alongside the saga state.

### Transitions

```
RECEIVED ──BarcodeValidated──► VALIDATED
         └─BarcodeInvalid────► REJECTED            (reason: INVALID_BARCODE)

VALIDATED ──BalanceReserved──► RESERVED_BALANCE ──► SETTLEMENT_SENT
          │                    (both in ONE transaction, with key + SettlePayment)
          └─InsufficientFunds► REJECTED            (reason: INSUFFICIENT_FUNDS)

SETTLEMENT_SENT ──SettlementConfirmed──────► DONE
                ├─SettlementRejected───────► REJECTED   + release
                ├─SettlementOutcomeUnknown─► SETTLEMENT_UNKNOWN
                └─(stale: swept by reconciliation, see below)

Reconciliation, before the give-up deadline:

SETTLEMENT_UNKNOWN ──query: SETTLED─────────► DONE
(and stale         ├─query: REJECTED────────► REJECTED + release
 SETTLEMENT_SENT)  ├─query: NEVER_SEEN──────► SETTLEMENT_SENT  (resend SettlePayment, same K)
                   └─IN_FLIGHT / unreachable► stays parked

Reconciliation, after the give-up deadline:

SETTLEMENT_UNKNOWN ──query: SETTLED / REJECTED──► as above
(and stale         └─query: NEVER_SEEN, then cancel(K):
 SETTLEMENT_SENT)      ├─CANCELLED──────────────► REJECTED + release  (reason: SETTLEMENT_ABANDONED)
                       ├─ALREADY_SETTLED────────► DONE
                       └─IN_FLIGHT / unreachable► stays parked
```

Any transition not drawn above is illegal and must be rejected by the
orchestrator's guard (and asserted in tests, §12). In particular both `DONE`
and `REJECTED` are absorbing: a late-arriving event targeting an
already-terminal saga is a logged no-op, never a transition. This is what
makes at-least-once Kafka delivery safe.

**The critical asymmetry:** a *rejection* is a business answer and
compensates. A *timeout* is the absence of an answer and must not.

**`RESERVED_BALANCE` → `SETTLEMENT_SENT` in one transaction.** When
`BalanceReserved` arrives, the orchestrator, in a single transaction:

1. moves `VALIDATED` → `RESERVED_BALANCE` → `SETTLEMENT_SENT`, recording both
   steps in the transition history,
2. mints and saves the settlement key,
3. inserts the `SettlePayment` outbox row.

If these were separate transactions, a crash between them would leave a saga
in `RESERVED_BALANCE` with no pending command, and nothing would ever move it
forward. `RESERVED_BALANCE` remains visible in the history and in the status
endpoint's step trail.

`SETTLEMENT_SENT` therefore means *settlement requested and askable*, not
*settlement call confirmed*. Because the key and the command commit
together, a saga in `SETTLEMENT_SENT` always has a key we can ask settlement
about, whether or not the command has been published or executed yet.

Sagas found in `SETTLEMENT_SENT` past a staleness threshold (participant
crashed, message stuck) are swept by the same reconciliation job as
`SETTLEMENT_UNKNOWN`, via the same query. The two differ only in how they got
there. Both resolve identically.

### Settlement key ownership

The settlement key is **minted by us** and **saved before any settle call
can happen**, because the `SettlePayment` command carrying it only exists
once that transaction commits.

This ordering is the load-bearing detail of the whole design. A key issued
by the settlement service is useless when the service hangs before
responding — there would be nothing to ask about. Because we mint and save
first:

- every retry, every redelivered `SettlePayment` and every reconciliation
  resend reuses the same key, so the settlement service can dedupe;
- a crash anywhere after the commit still leaves a durable record of what to
  ask about;
- reconciliation always has a question it can pose.

The key is deterministic, derived from the saga id.

### Retry, backoff, circuit breaker

Resilience4j, inside the Settlement Participant. Retry with exponential
backoff and jitter on timeouts and 5xx only — **never** on an explicit
business rejection, which is a final answer. A circuit breaker guards the
settlement client.

When retries are exhausted or the circuit is open, the participant reports
`SettlementOutcomeUnknown` and the orchestrator parks the saga. It does
**not** compensate.

### Reconciliation job

A `@Scheduled` job that resolves parked and stale sagas. One round:

1. **Claim.** In a short transaction, select due sagas with
   `FOR UPDATE SKIP LOCKED` (so multiple instances cannot claim the same
   saga) and push their `next_attempt_at` forward as a lease. Commit. No
   database lock is held across the network call.
2. **Ask.** Outside any transaction, `query(key)` the settlement service.
3. **Decide.** Map the answer to an outcome (below). Only past the give-up
   deadline does a `NEVER_SEEN` lead to `cancel(key)`.
4. **Apply.** Call the orchestrator's transition function with the outcome.
   It locks the saga row and checks the expected state, so if a late Kafka
   event already resolved the saga in the meantime, the call is a no-op.

The settlement service's contract has three operations, all addressed by
our key K:

| Operation | Asks | Returns |
|---|---|---|
| `settle(K, amount)` | Pay this, once | `SETTLED`, `REJECTED`. Dedupes on K. Rejects a cancelled K. |
| `query(K)` | What do you know about K, right now? | `SETTLED`, `REJECTED`, `IN_FLIGHT`, `NEVER_SEEN` |
| `cancel(K)` | Never execute K from now on | `CANCELLED`, `ALREADY_SETTLED`, `ALREADY_REJECTED`, `IN_FLIGHT` |

#### `NEVER_SEEN` before the deadline: resend

`NEVER_SEEN` means our request was lost on the way. The payer still wants
the boleto paid and the funds are still held, so the right move is forward
recovery, not compensation. The orchestrator moves the saga back to
`SETTLEMENT_SENT` and commits a new `SettlePayment(K)` outbox row with the
**same key K**. If the original request surfaces later, settlement sees K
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

Past the deadline, reconciliation stops resending. To refund it must be
certain the payment can never happen later, and `NEVER_SEEN` does not give
that certainty. It describes only the moment of the query. A `settle(K)` sent
earlier may still be on its way (stuck in the network, in Kafka, or in a
participant paused mid-call), and a timeout only tells us we stopped
waiting, not that the request disappeared. Refunding on `NEVER_SEEN` alone
risks the payer being refunded and the boleto being paid.

So reconciliation calls `cancel(K)`, the **fence**. Settlement atomically
marks K as cancelled unless it already handled K:

| `cancel(K)` returns | Meaning | Saga goes to |
|---|---|---|
| `CANCELLED` | K never executed and now never will. Any later `settle(K)` is rejected. | `REJECTED` + release (reason `SETTLEMENT_ABANDONED`) |
| `ALREADY_SETTLED` | Settlement won the race | `DONE` + capture |
| `IN_FLIGHT` | Settlement is processing K right now | stays parked, asked again next round |
| `ALREADY_REJECTED` | Settlement refused K in the meantime | `REJECTED` + release (reason `SETTLEMENT_REJECTED`) |

Only after `CANCELLED` is compensation safe. A delayed `settle(K)` afterwards
gets a business rejection, the participant reports `SettlementRejected`, and
the orchestrator ignores it because the saga is already terminal.

If settlement is unreachable past the deadline, the saga stays parked with
funds held. Without a successful `cancel` there is no safe refund. This is
logged at error level and visible on the status endpoint.

Parked sagas carry an attempt counter and a next-attempt timestamp with
backoff, so a persistently unreachable settlement service does not produce a
hot loop.

### Idempotency

Three distinct layers, often conflated:

1. **`Idempotency-Key` header** — unique constraint on the key. A replay
   returns the *original* workflow id without creating a second saga.
2. **Idempotent consumers** — every Kafka message can arrive more than once
   (§9). The orchestrator absorbs duplicates through its state guard.
   Participants dedupe on their own: a reservation is unique per saga id, so
   a duplicate `ReserveBalance` re-emits `BalanceReserved` for the existing
   reservation rather than holding funds twice. A duplicate `SettlePayment`
   reuses the same key, which settlement dedupes.
3. **Idempotent compensation** — release is reachable from the Kafka path
   and from reconciliation. It is keyed on the reservation id and guarded so
   a double release cannot double-credit.

**Reservation lifecycle.** A reservation is `HELD`, then exactly one of
`CAPTURED` or `RELEASED`, and every terminal saga lands on one:

| Saga outcome | Reservation |
|---|---|
| `DONE` | **Captured** — debited for real, reservation closed |
| `REJECTED` after reservation | **Released** — funds returned |
| `REJECTED` before reservation | No reservation existed; nothing to do |

Both *capture* and *release* are keyed on the reservation id and are
idempotent: applying either twice is a no-op, and a reservation already in a
terminal state cannot be moved to the other one. The orchestrator's
absorbing terminal states already mean only one of the two commands is ever
issued for a saga. The reservation guard is defence in depth against the
worst bug available here, a saga that is both captured and released.

**Implementer's calls** (settled here so they are not re-decided):

- The `Idempotency-Key` is scoped to the key alone, and the stored record
  retains a hash of the request body. A replay of the same key with a
  *different* body is a client error: respond `409 Conflict`, do not
  silently return the original workflow id.
- A replay arriving while the first request is still in flight resolves on
  the unique constraint, then reads the existing saga and returns its
  workflow id. The response is the current state, whatever it is.
- Idempotency keys are retained indefinitely for this exercise. Production
  would expire them; that is noted, not built.

### Logging without PII

Logged: saga id, state, step, reason code, timings, attempt counts, outbox
row id (as event id).
**Never logged:** full barcode, beneficiário document, payer document.

Barcodes appear only as `****{last4}` via a dedicated masking utility, so
masking is enforced in one place rather than remembered at each call site.
Logs are structured (JSON) and carry the saga id as a correlation field.

---

## 8. Demo hooks — magic values

Failure paths are invisible unless they can be triggered on demand. The
**amount in centavos**, genuinely parsed from the barcode, selects mock
settlement behaviour:

| Amount ends with | Behaviour | Demonstrates |
|---|---|---|
| anything else | Settles immediately | Happy path → `DONE` |
| `.66` | Business rejection | Compensation → `REJECTED` |
| `.77` | Hangs past timeout, settles internally | **Park → reconcile → `DONE`** |
| `.88` | Every `settle(K)` hangs and is dropped without registering K, until reconciliation has queried K once. After that, `settle(K)` settles normally. | **Park → `NEVER_SEEN` → resend → `DONE`** |
| `.99` | Fails twice, then succeeds | Retry + backoff → `DONE` without parking |

Insufficient funds is triggered by amount vs. the seeded balance.

The barcode remains fully valid and its DV must still pass. The magic value
is read **only** by `MockSettlementService` — no production path branches on
it. Documented in the README as a demo affordance.

The `.77` case is the one to demo: it is the premature-compensation scenario
this design exists to handle correctly.

---

## 9. Architecture

### C4 — Level 1: System Context

```mermaid
C4Context
    title System Context — Boleto Payment Service

    Person(payer, "Payer / API client", "Inquires boletos and issues payments")

    System(bps, "Boleto Payment Service", "Validates boletos and executes payments through an orchestrated SAGA")

    System_Ext(settlement, "Settlement Service", "MOCKED — external settlement network")
    System_Ext(registry, "Beneficiário Registry", "MOCKED — bank registry (CIP/SPB)")

    Rel(payer, bps, "REST + JSON", "HTTPS")
    Rel(bps, settlement, "Settle / query / cancel by key", "HTTP")
    Rel(bps, registry, "Resolve beneficiário", "HTTP")

    UpdateElementStyle(settlement, $bgColor="grey")
    UpdateElementStyle(registry, $bgColor="grey")
```

Grey = mocked. Both external systems are in-process fakes; their boundaries
are real interfaces so the mocking is visible rather than assumed.

### C4 — Level 2: Containers

```mermaid
C4Container
    title Containers — Boleto Payment Service

    Person(payer, "API client")

    Container_Boundary(c, "Boleto Payment Service, one Spring Boot app") {
        Container(api, "REST API", "Spring Boot / springdoc", "3 endpoints + Swagger UI")
        Container(orch, "SAGA Orchestrator", "Kafka consumer + transition function", "SINGLE WRITER of saga state. No external I/O")
        Container(parts, "Validation + Balance Participants", "Kafka consumers", "Validate barcode, reserve / capture / release funds")
        Container(sp, "Settlement Participant", "Kafka consumer + Resilience4j", "Calls settlement with retry and circuit breaker")
        Container(recon, "Reconciliation Job", "@Scheduled", "Resolves parked and stale sagas")
        Container(outbox, "Outbox Dispatcher", "@Scheduled", "Publishes committed outbox rows to Kafka")
    }

    ContainerDb(pg, "PostgreSQL", "Postgres 16", "Saga state + history, outbox, idempotency keys, balances, reservations")
    ContainerQueue(kafka, "Kafka", "Kafka 3.7 KRaft", "payment.commands, settlement.commands, payment.events")
    Container_Ext(mock, "Mock Settlement", "In-process", "MOCKED. settle, query, cancel by key")

    Rel(payer, api, "REST", "HTTPS")
    Rel(api, orch, "start(payment)")
    Rel(orch, pg, "State + outbox row", "one transaction")
    Rel(parts, pg, "Business change + outbox row", "one transaction")
    Rel(sp, pg, "Outcome outbox row")
    Rel(outbox, pg, "Poll unpublished rows")
    Rel(outbox, kafka, "Publish")
    Rel(kafka, orch, "Events")
    Rel(kafka, parts, "Commands")
    Rel(kafka, sp, "SettlePayment")
    Rel(sp, mock, "settle(key)")
    Rel(recon, pg, "Claim parked (SKIP LOCKED)")
    Rel(recon, mock, "query / cancel by key")
    Rel(recon, orch, "apply(outcome)")

    UpdateElementStyle(mock, $bgColor="grey")
```

**The single-writer property is the architectural claim.** Only the
Orchestrator mutates saga state. Participants do work and report; they never
transition. The REST API and the reconciliation job call the orchestrator's
functions rather than writing state themselves. "Single writer" means a
single code path, not a single thread: the transition function locks the
saga row and checks the expected current state, so the Kafka consumer and
the reconciliation job can never interleave a transition.

### Kafka topology

| Topic | Produced by (via outbox) | Consumed by | Key |
|---|---|---|---|
| `payment.commands` | Orchestrator | Validation + Balance Participants | saga id |
| `settlement.commands` | Orchestrator | Settlement Participant | saga id |
| `payment.events` | All participants | Orchestrator | saga id |
| `payment.dlq` | Consumer error handler | — (inspected by hand) | saga id |

Keying by saga id guarantees per-saga ordering within a partition while
allowing parallelism across sagas. Settlement has its own topic so a slow
settlement call cannot delay validation or balance commands.

Consumers commit their Kafka offset only **after** their database
transaction commits. A crash between the two redelivers the message, which
the idempotent consumers absorb (§7). A message that keeps failing to
process (deserialisation error, bug) goes to `payment.dlq` after a bounded
number of retries, and the saga stays visibly in its current state.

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
| Row committed, publish fails (broker down, timeout) | Row stays unpublished | The dispatcher, on a later poll, with backoff |
| Publish succeeded, crash before marking the row published | Row is published again | Nobody needs to. Consumers dedupe (§7, idempotency layer 2) |
| Row can never be published (serialisation error, oversized) | After N attempts the row is marked `FAILED` and logged at error level | A human. The saga stays visibly in its current state on the status endpoint. |

Dispatcher rules:

- **Confirmed send.** Producer uses `acks=all` and `enable.idempotence=true`.
  The dispatcher waits for the broker ack (`send().get(timeout)`) before
  setting `published_at`. A row is never marked published on hope.
- **Backoff.** A failed send increments `attempts` and pushes
  `next_attempt_at` out exponentially, so a broker outage does not hot-loop.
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
every 200ms (§13). Each cycle is one transaction:

```sql
-- 1. Single dispatcher. If another instance holds the lock, skip this cycle.
SELECT pg_try_advisory_xact_lock(42);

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
   `status = 'FAILED'` after N attempts.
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

## 10. Sequence diagrams

Every arrow below exists in the code. Arrows into Kafka always come from the
Outbox Dispatcher, never directly from the component that decided to send.
§10.0 shows the relay mechanics once. Later diagrams draw each hop as
"transaction with outbox row", then "dispatcher publishes".

### 10.0 Outbox relay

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

### 10.1 Happy path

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
    O->>DB: tx: VALIDATED → RESERVED_BALANCE → SETTLEMENT_SENT<br/>+ settlement key K + outbox(SettlePayment)
    Note over O,DB: K is saved before any settle call can exist,<br/>so we can always ask settlement about K later.

    D->>K: publish SettlePayment(K)
    K->>SP: SettlePayment(K)
    SP->>S: settle(K, amount)
    S-->>SP: SETTLED
    SP->>DB: tx: outbox(SettlementConfirmed)
    D->>K: publish SettlementConfirmed
    K->>O: SettlementConfirmed
    O->>DB: tx: SETTLEMENT_SENT → DONE + outbox(CaptureReservation)

    D->>K: publish CaptureReservation
    K->>B: CaptureReservation
    B->>DB: tx: R HELD → CAPTURED + outbox(ReservationCaptured)

    C->>API: GET /payments/status?workflowId=…
    API->>DB: read saga
    API-->>C: { status: DONE, reservation: CAPTURED }
```

### 10.2 Settlement rejects — compensation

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

    Note over O,DB: State = SETTLEMENT_SENT, key K saved,<br/>SettlePayment(K) published
    K->>SP: SettlePayment(K)
    SP->>S: settle(K, amount)
    S-->>SP: REJECTED (business answer)
    Note over SP,S: A rejection is an answer. No retry.
    SP->>DB: tx: outbox(SettlementRejected)
    D->>K: publish SettlementRejected
    K->>O: SettlementRejected
    O->>DB: tx: SETTLEMENT_SENT → REJECTED (SETTLEMENT_REJECTED)<br/>+ outbox(ReleaseReservation)
    D->>K: publish ReleaseReservation
    K->>B: ReleaseReservation
    B->>DB: tx: R HELD → RELEASED (idempotent) + outbox(ReservationReleased)
```

### 10.3 Timeout → park → reconcile to `DONE`

**The scenario this design exists for.** Amount ending in `.77`.

```mermaid
sequenceDiagram
    autonumber
    participant O as Orchestrator
    participant DB as Postgres
    participant D as Outbox Dispatcher
    participant K as Kafka
    participant SP as Settlement Participant
    participant S as Settlement (mock)
    participant R as Reconciliation Job

    Note over O,DB: State = SETTLEMENT_SENT, key K saved,<br/>SettlePayment(K) published
    K->>SP: SettlePayment(K)
    SP->>S: settle(K) attempt 1
    S--xSP: timeout (2s)
    Note over SP,S: Backoff + jitter. Same key K.
    SP->>S: settle(K) attempt 2
    S--xSP: timeout
    SP->>S: settle(K) attempt 3
    S--xSP: timeout

    rect rgb(255, 243, 205)
        Note over SP,S: Retries exhausted. Outcome UNKNOWN,<br/>money may have moved. DO NOT COMPENSATE.
        SP->>DB: tx: outbox(SettlementOutcomeUnknown)
        D->>K: publish SettlementOutcomeUnknown
        K->>O: SettlementOutcomeUnknown
        O->>DB: tx: SETTLEMENT_SENT → SETTLEMENT_UNKNOWN<br/>next_attempt_at set, reservation stays HELD
    end

    Note over S: Internally, settlement of K completed

    R->>DB: tx: claim due parked sagas (SKIP LOCKED), push lease
    R->>S: query(K)
    S-->>R: SETTLED

    rect rgb(212, 237, 218)
        Note over R,O: Truth recovered. Same transition function<br/>as the Kafka path.
        R->>O: apply(SettlementConfirmed)
        O->>DB: tx: SETTLEMENT_UNKNOWN → DONE + outbox(CaptureReservation)
    end
```

The capture then proceeds exactly as at the end of §10.1. Had the query
returned `REJECTED`, the same job would have moved the saga to `REJECTED`
with a release. Had it returned `IN_FLIGHT`, the saga stays parked with
backoff. `NEVER_SEEN` is handled in §10.4 and §10.5.

### 10.4 Reconcile `NEVER_SEEN` before the deadline — resend

Amount ending in `.88`, or a saga left stale in `SETTLEMENT_SENT`.

```mermaid
sequenceDiagram
    autonumber
    participant R as Reconciliation Job
    participant S as Settlement (mock)
    participant O as Orchestrator
    participant DB as Postgres
    participant D as Outbox Dispatcher
    participant K as Kafka
    participant SP as Settlement Participant

    Note over R: Saga parked, deadline not reached. Key K.
    R->>S: query(K)
    S-->>R: NEVER_SEEN
    Note over R,S: Our request was lost on the way.<br/>Retry the payment, do not refund.
    R->>O: apply(SettlementNotSeen)
    O->>DB: tx: SETTLEMENT_UNKNOWN → SETTLEMENT_SENT<br/>+ outbox(SettlePayment(K)), resend count + 1
    Note over O,DB: Same key K. If the lost request surfaces later,<br/>settlement dedupes it.

    D->>K: publish SettlePayment(K)
    K->>SP: SettlePayment(K)
    SP->>S: settle(K, amount)
    S-->>SP: SETTLED
    SP->>DB: tx: outbox(SettlementConfirmed)
    D->>K: publish SettlementConfirmed
    K->>O: SettlementConfirmed
    O->>DB: tx: SETTLEMENT_SENT → DONE + outbox(CaptureReservation)
```

### 10.5 Give-up deadline reached — fence, then compensate

Reached only when a payment keeps failing to reach settlement for the whole
settlement window. Covered by an integration test with an injected `Clock`,
not by a live demo.

```mermaid
sequenceDiagram
    autonumber
    participant R as Reconciliation Job
    participant S as Settlement (mock)
    participant O as Orchestrator
    participant DB as Postgres
    participant K as Kafka
    participant SP as Settlement Participant

    Note over R: Saga parked, give-up deadline passed. Key K.
    R->>S: query(K)
    S-->>R: NEVER_SEEN
    Note over R,S: Not safe to refund yet. An earlier settle(K) may still be<br/>in the outbox, in Kafka, or on the network.
    R->>S: cancel(K)

    alt K never executed
        S-->>R: CANCELLED, K fenced
        R->>O: apply(SettlementCancelled)
        O->>DB: tx: → REJECTED (SETTLEMENT_ABANDONED)<br/>+ outbox(ReleaseReservation)
    else Settlement won the race
        S-->>R: ALREADY_SETTLED
        R->>O: apply(SettlementConfirmed)
        O->>DB: tx: → DONE + outbox(CaptureReservation)
    end

    Note over K,SP: Later, a delayed SettlePayment(K) arrives
    K->>SP: SettlePayment(K)
    SP->>S: settle(K)
    S-->>SP: REJECTED (K cancelled)
    SP->>DB: tx: outbox(SettlementRejected)
    Note over O,DB: Saga already terminal. Event is a logged no-op.
```

### 10.6 Idempotent replay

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

---

## 11. API surface

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/v1/boletos?code={barcode\|linhaDigitavel}` | Inquiry |
| `POST` | `/api/v1/payments` | Issue payment (`Idempotency-Key` required) |
| `GET` | `/api/v1/payments/status?workflowId={id}` | Status |

Swagger UI at `/swagger-ui.html`.

**Inquiry response** carries explicit provenance so computed and mocked data
cannot be confused:

```json
{
  "normalizedBarcode": "****3456",
  "type": "BANK_TITULO",
  "valid": true,
  "amount": { "value": "1234.56", "currency": "BRL", "source": "COMPUTED" },
  "dueDate": { "value": "2025-03-15", "source": "COMPUTED" },
  "beneficiario": { "name": "…", "source": "MOCKED" }
}
```

For arrecadação:

```json
"dueDate": {
  "value": null,
  "source": "NOT_AVAILABLE",
  "reason": "Arrecadação barcodes do not encode a due date"
}
```

**Status response** returns status, step, and reason as required, plus the
transition history (so `RESERVED_BALANCE` is visible even though it is
passed through in the same transaction as `SETTLEMENT_SENT`), the
reservation state, attempt counts for parked sagas, the resend count, and
the give-up deadline, so the retry story is visible.

Error responses use RFC 7807 Problem Details with enumerated reason codes.

---

## 12. Testing

| Layer | Tool | Covers |
|---|---|---|
| Unit | JUnit 5 | DV algorithms both families; normalisation; **state transition table incl. illegal transitions**; masking |
| Unit | JUnit 5 | Orchestrator transitions with mocked participants |
| Integration | Testcontainers (Kafka + Postgres) | End-to-end saga; outbox; consumer idempotency |
| Integration | Testcontainers | **Outbox failure** — broker down then up, rows published in order, none lost |
| Integration | Testcontainers | **Compensation** — via Kafka path and via reconciliation |
| Integration | Testcontainers | **Concurrency** — parallel identical `Idempotency-Key`; exactly one saga |
| Integration | Testcontainers + Resilience4j test support | **Timeout/circuit** — park without compensating; then self-heal |

Required explicit cases, drawn from the brief:

1. Valid and invalid barcodes, both families, including DV-off-by-one.
2. Every legal transition, and rejection of every illegal one.
3. Compensation fires on rejection; **does not** fire on timeout.
4. Concurrent duplicate idempotency keys → one saga, one charge.
5. Parked saga reconciles to `DONE`, to `REJECTED`, and stays parked on
   `IN_FLIGHT`.
6. Double compensation does not double-credit.
7. Duplicate `ReserveBalance` and `SettlePayment` deliveries hold funds and
   settle exactly once.
8. `NEVER_SEEN` before the deadline resends with the same key and reaches
   `DONE`. A late copy of the original request settles nothing twice.
9. Past the deadline, `NEVER_SEEN` → `cancel` → `REJECTED` with release, and
   a delayed `settle(K)` afterwards is rejected. The saga stays `REJECTED`.
10. Past the deadline with settlement unreachable, the saga stays parked
    and funds stay held.

**Determinism.** Circuit-breaker state is driven programmatically via
Resilience4j's test support rather than by wall-clock waiting, and time is
injected via `Clock`. No `Thread.sleep` in assertions. Flaky timing tests
would undermine the exact claims this exercise rests on.

**Fixtures.** DV tests use real boleto samples. A self-generated fixture
validates the implementation against itself and proves nothing.

---

## 13. Running it

```bash
docker compose up --build      # Kafka (KRaft) + Postgres + app
```

Compose uses healthchecks with `depends_on: service_healthy`, so the app
waits for Kafka and Postgres rather than crash-looping. Topics are created
idempotently at startup. **Cold `docker compose up` on a clean machine is a
hard acceptance criterion**, not an aspiration — it is how the reviewer
forms their first impression.

Flyway manages schema. Balances are seeded at startup and the seed is
documented so insufficient-funds is reproducible.

### Timing defaults

These are tuned so the interesting path is *watchable* in a live demo. All
are externalised to config.

| Setting | Default | Why |
|---|---|---|
| Outbox poll interval | 200ms | Hops feel immediate in a demo |
| Settlement call timeout | 2s | Fails fast enough to watch |
| Retry attempts | 3 | Visible in logs without tedium |
| Backoff | 500ms, ×2, ±20% jitter | Park reached in ~7.5s |
| Circuit breaker | 10-call window, 50% threshold, minimum 5 calls | One `.77` saga (3 calls) does not open it. Two in a row do. |
| Circuit open duration | 10s | Long enough to observe, short enough to recover |
| Reconciliation interval | 5s | Park → self-heal visible in well under a minute |
| Settlement window (give-up deadline) | 30 min | Long enough for any transient outage. Exercised in tests with an injected `Clock`. |
| `SETTLEMENT_SENT` staleness | 30s | Well past the ~7.5s retry budget, so the sweep does not race a live call |

The `.77` sequence parks after ~7.5s and is resolved by the next
reconciliation run, so it reaches `DONE` roughly 10–15 seconds after the
`POST`. A reviewer can poll status a few times and watch it resolve.

### Pinned versions

Pinned, not floating, so a cold start cannot break on an upstream release:
Spring Boot 3.3.x, Java 21, Postgres 16, Kafka 3.7 (KRaft — **no
ZooKeeper**), Testcontainers 1.21.4+ (earlier releases cannot talk to Docker Engine 29, which dropped the old API versions they request), springdoc-openapi 2.5.x, Resilience4j 2.x.

The app image builds with a multi-stage Dockerfile using the committed
Maven wrapper, so no local Maven is required.

### Smoke script

A committed `smoke.sh` walks the demo end to end — inquiry, happy-path
payment, the `.66` rejection, and the `.77` park-and-reconcile — polling
status and printing transitions. It gives the reviewer a one-command tour
and doubles as executable proof the endpoints work as documented.

---

## 14. Left to the implementer

Decisions deliberately not fixed here:

- Package layout and module boundaries.
- Whether validation and balance are separate `@KafkaListener` beans or one
  dispatcher.
- Tuning of the §13 timing defaults, if a demo proves awkward.
- Postgres schema details beyond the entities implied above.
- DTO/record shapes beyond the provenance contract in §11.

Constraints that are **not** negotiable, because the design rests on them:

1. Only the Orchestrator writes saga state, and it performs no external I/O.
2. The settlement key is saved in the same transaction as the
   `SettlePayment` command, before any settle call can happen.
3. Timeouts never compensate. `NEVER_SEEN` resends with the same key
   until the give-up deadline, and compensates only after a successful
   `cancel` fence.
4. Every state change and the message it causes commit in one transaction
   (outbox), for the orchestrator and every participant.
5. Every consumer is idempotent. Capture and release are idempotent and
   mutually exclusive.
6. Barcodes are never logged unmasked.
7. The diagrams in this document match the code. A code change that breaks
   one updates the diagram in the same commit.
