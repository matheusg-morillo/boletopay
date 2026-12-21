# The saga

[Back to the README](../README.md)

An orchestrator with a persisted transition table. A single `SagaOrchestratorService` owns all state transitions; participants (validation, balance, settlement) are independent Kafka consumers that do work and report results back. Legal transitions live in one class (`TransitionTable`), and every message is published through the transactional outbox.

## Components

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
call can take ~8s with retries (see [the timing table](#retry-backoff-circuit-breaker)). Inside the orchestrator it would hold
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

## Commands and events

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

## States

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

## Transitions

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
`POST` for a key settlement already holds is idempotent (see [mocks.md](mocks.md#settlement-service)).

Any transition not drawn above is illegal and must be rejected by the
orchestrator's guard (and asserted in tests, see [testing.md](testing.md#required-cases)). In particular both `DONE`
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

## Settlement key ownership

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

## Retry, backoff, circuit breaker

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
| Circuit breaker | 10-call window, 50% threshold, minimum 5 calls | The polling `GET`s count too, so how many successes sit in the window when a call fails depends on timing. Consecutive `LOSE_RESPONSE` payments can open the breaker, and the next query is then refused and backs off. |
| Circuit open duration | 10s | Long enough to observe, short enough to recover |
| Accept timeout (`saga.accept-timeout`) | 30s | Well past the retry budget, so the scheduler does not race a live `POST` |
| Poll interval (`saga.poll-interval`) | 2s | Matches the mock's `resolve-after`, so a default payment is settled by the second or third poll |
| Scheduler interval (`reconciliation.interval`) | 1s | Must not exceed the poll interval |
| Step timeout (`saga.step-timeout`) | 30s | Validation and reservation answer in milliseconds, so 30s only fires when a message was lost |
| Scheduler lease (`reconciliation.lease`) | 30s | A lost reply re-claims the saga after the lease |
| Settlement window (give-up deadline) | 30 min | Long enough for any transient outage. Exercised in tests with an injected `Clock`. |

All of them are externalised to configuration: `outbox.poll-interval`, `settlement.timeout`, `settlement.retry.*`, `settlement.circuit-breaker.*` (window type and size, failure rate threshold, minimum calls, open duration), `saga.accept-timeout`, `saga.poll-interval`, `saga.step-timeout`, `saga.settlement-window`, `reconciliation.interval`, `reconciliation.lease`, `reconciliation.batch` and, for the mock, `mock-settlement.resolve-after` (2s) and `mock-settlement.hang` (5s). The backoff multiplier (2) and jitter (20%) are fixed in code. A `LOSE_RESPONSE` payment parks after about 7.5s and is resolved by the first query.

## Settlement scheduler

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

### `NEVER_SEEN` before the deadline: resend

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

### Give-up deadline: fence, then compensate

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

## Sequence diagrams

Every arrow below exists in the code. Arrows into Kafka always come from the
Outbox Dispatcher, never directly from the component that decided to send.
The relay itself is in [outbox.md](outbox.md#sequence-diagram). The diagrams draw each hop as
"transaction with outbox row", then "dispatcher publishes".

### Happy path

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

### Settlement rejects: compensation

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

### Timeout, park, query finds `SETTLED`

**The scenario this design exists for.** Mock mode `LOSE_RESPONSE`. Settlement records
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

In mock mode `NO_RESPONSE` the queries time out too. Each one comes back as `UNREACHABLE`, so the saga stays in `SETTLEMENT_UNKNOWN`, adds one to `attempts` and backs off (10s, 20s, 40s, up to 5 minutes). It never compensates, not even past the deadline, because settlement may have paid. The first query that is answered finds `SETTLED` and moves it to `DONE`.

### `NEVER_SEEN` before the deadline: resend

The request never reached settlement, for example because the provider was down.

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

### Give-up deadline reached: fence, then compensate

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

### Idempotent replay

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

## Idempotency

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
