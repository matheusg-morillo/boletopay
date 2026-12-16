# Asynchronous settlement, polled by the orchestrator

Date: 2026-12-16. Changes the settlement leg of the saga described in
`2025-12-12-boleto-payment-saga-design.md` and the README (section 5).
Validation, balance, idempotency and the outbox stay as they are.

## Intent

Today the settlement participant calls a synchronous settlement API: one
`POST /settlements/{key}` returns the final outcome. Because nothing ever
answers "I have your request", `SETTLEMENT_SENT` cannot be entered by an
event. It is entered in the same apply as `BalanceReserved`, which forces a
two-state transition (`VALIDATED → RESERVED_BALANCE → SETTLEMENT_SENT`) and the
`Transition.path` loop in `SagaOrchestratorService.apply`.

Settlement becomes asynchronous: it accepts a request (`202`) and the outcome
is read later. The acceptance is a real fact and becomes the trigger of
`SETTLEMENT_SENT`. `RESERVED_BALANCE` becomes a state the saga actually rests
in, and every transition has one target state.

Following the usual orchestrated-saga rule, the orchestrator owns time
(timers, timeouts, deadlines) and participants stay stateless
request/reply. The orchestrator polls settlement by sending commands to the
participant, on the schedule it already keeps in `saga.next_attempt_at`.

## Goals, non-goals, anti-goals

**Goals**
- Every entry in `TransitionTable` has exactly one target state.
  `Transition.path` becomes `Transition.to`; the loop in `apply` goes away.
- Settlement acceptance (`SettlementAccepted`) drives `RESERVED_BALANCE →
  SETTLEMENT_SENT`.
- One scheduler in payment drives all settlement follow-up (polling,
  reconciliation, give-up) by sending commands. Payment no longer calls
  settlement synchronously: `SettlementStatusGateway` and its in-process
  adapter are removed.
- The settlement participant handles three commands, each one HTTP call
  plus one outbox write, with no state of its own.
- The demo scenarios (`.66`, `.77`, `.88`, `.99`) still demonstrate what they
  demonstrate today.

**Non-goals**
- A webhook/callback from settlement. Polling was chosen.
- A synchronous polling window inside the participant. Rejected (see
  Approaches); can be added later if measured latency justifies it.
- Changes to balance, validation, idempotency, outbox, topics.

**Anti-goals**
- The two waiting states collapsing into one again. `SETTLEMENT_SENT` means
  "settlement has the request, outcome pending". `SETTLEMENT_UNKNOWN` means
  "we do not know whether settlement has the request".
- Any path that releases funds on a timeout. Only a business rejection or a
  successful cancel after the deadline releases funds (unchanged invariant).
- A participant that keeps its own pending table or scheduler.

## Approaches

**How the outcome comes back**

| | Approach | Trade-off | Decision |
|---|---|---|---|
| A | Webhook from settlement to a new inbound endpoint | Common in payment providers; new inbound HTTP adapter, idempotent by key | Rejected by the author |
| B | Polling `GET /settlements/{key}` | No new inbound surface; needs a poller | **Chosen** |

**Where the poller lives**

| | Approach | Trade-off | Decision |
|---|---|---|---|
| A | Inside the settlement participant (own pending table + job) | Participant hides the external async protocol, but gains state and a scheduler | Rejected |
| B | Reconciliation also polls `SETTLEMENT_SENT` (sync gateway) | No new parts, but both waiting states are resolved the same way and reconciliation learns the happy path | Rejected |
| C | Orchestrator scheduler sends `QuerySettlement` commands; participant replies with an event | Canonical orchestration (orchestrator owns time); reuses `next_attempt_at` + `claimDue`; one Kafka round trip per poll | **Chosen** |
| C+ | C plus a short synchronous polling window in the participant after the `202` | Lower latency in the common case; blocks the consumer thread (head-of-line blocking on the partition, `max.poll.interval.ms` risk) and C is still needed for crashes | Rejected for now |

**Reconciliation**

| | Approach | Trade-off | Decision |
|---|---|---|---|
| A | Unify: the same scheduler sends `QuerySettlement` / `CancelSettlement` for every waiting state | Cancel also becomes a command round trip; one way to talk to settlement | **Chosen** |
| B | Keep sync reconciliation for `SETTLEMENT_UNKNOWN`, commands only for `SETTLEMENT_SENT` | Less work; two ways to ask the same question | Rejected |

## State machine

```
RECEIVED ──BARCODE_VALIDATED──► VALIDATED          + ReserveBalance
         └─BARCODE_INVALID────► REJECTED           (INVALID_BARCODE)

VALIDATED ──BALANCE_RESERVED──► RESERVED_BALANCE   + key K + SettlePayment(K)
          └─INSUFFICIENT_FUNDS► REJECTED           (INSUFFICIENT_FUNDS)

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
                   ├─SETTLEMENT_ACCEPTED───► SETTLEMENT_SENT   (late acceptance, or query found IN_FLIGHT)
                   └─SETTLEMENT_CANCELLED──► REJECTED  + ReleaseReservation (SETTLEMENT_ABANDONED)
```

`IN_FLIGHT` from a query is not a transition in `SETTLEMENT_SENT`: it only
reschedules the next poll. In `SETTLEMENT_UNKNOWN`, `IN_FLIGHT` proves
settlement has the request, so it applies `SETTLEMENT_ACCEPTED` and the saga
moves to `SETTLEMENT_SENT` (builder's call to confirm; see Left to the
builder).

`RESERVED_BALANCE` accepting `SETTLEMENT_CONFIRMED` / `SETTLEMENT_REJECTED`
directly is not needed: outcomes only arrive as answers to a query, and
queries are only sent in `SETTLEMENT_SENT` and `SETTLEMENT_UNKNOWN`.

## Messages

New, in `SagaMessage`:

- Commands (on `settlement.commands`): `QuerySettlement(sagaId, settlementKey)`,
  `CancelSettlement(sagaId, settlementKey)`.
- Events (on `payment.events`): `SettlementAccepted(sagaId)`,
  `SettlementStatus(sagaId, status)` with `SETTLED | REJECTED | IN_FLIGHT |
  NEVER_SEEN | UNREACHABLE`, `SettlementCancelResult(sagaId, outcome)` with
  `CANCELLED | ALREADY_SETTLED | ALREADY_REJECTED | IN_FLIGHT | UNREACHABLE`.

`SettlePayment` stays. `SettlementConfirmed` and `SettlementRejected` stop
being published by the participant; the orchestrator maps `SettlementStatus`
to the existing triggers. Whether the two records are deleted or kept for
in-flight messages during rollout is left to the builder.
`SettlementOutcomeUnknown` stays (the `POST` itself failed).

## Settlement participant

Stateless. `SettlementCommandListener` dispatches three commands; each one
is a protected HTTP call (existing Retry + CircuitBreaker) outside any
transaction, then one outbox write:

| Command | HTTP | Publishes |
|---|---|---|
| `SettlePayment(K)` | `POST /settlements/K` | `202` → `SettlementAccepted`; unavailable → `SettlementOutcomeUnknown` |
| `QuerySettlement(K)` | `GET /settlements/K` | `SettlementStatus(status)`; unavailable → `SettlementStatus(UNREACHABLE)` |
| `CancelSettlement(K)` | `POST /settlements/K/cancel` | `SettlementCancelResult(outcome)`; unavailable → `SettlementCancelResult(UNREACHABLE)` |

`SettlementProvider.settle` returns acceptance instead of an outcome.
`SettlementQueriesUseCase` (today's in-process port used by payment) is
replaced by command-handling use cases in `settlement/application/port/in`.

## Scheduler (replaces `ReconcileSettlementsService`)

One `@Scheduled` round, single-instance-safe as today:

1. **Claim** due sagas with the existing `claimDue` (`UPDATE ... RETURNING`,
   `FOR UPDATE SKIP LOCKED`, lease pushes `next_attempt_at` forward), widened
   to `state IN ('RESERVED_BALANCE', 'SETTLEMENT_SENT', 'SETTLEMENT_UNKNOWN')`.
   The separate `findTimedOut` pass goes away.
2. For each claimed saga, in the orchestrator (row lock, one transaction):
   - `RESERVED_BALANCE`: apply `SETTLEMENT_TIMED_OUT`.
   - `SETTLEMENT_SENT` / `SETTLEMENT_UNKNOWN`: append `QuerySettlement(K)` to
     the outbox.

The scheduler makes no HTTP calls, so a hanging settlement can no longer
stall it.

**Handling replies** (orchestrator, `handle`):

| Reply | `SETTLEMENT_SENT` | `SETTLEMENT_UNKNOWN` |
|---|---|---|
| `SETTLED` | `SETTLEMENT_CONFIRMED` | `SETTLEMENT_CONFIRMED` |
| `REJECTED` | `SETTLEMENT_REJECTED` | `SETTLEMENT_REJECTED` |
| `IN_FLIGHT` | stay, `next_attempt_at = now + poll-interval` | `SETTLEMENT_ACCEPTED` |
| `NEVER_SEEN`, before deadline | `SETTLEMENT_NOT_SEEN` + error log | `SETTLEMENT_NOT_SEEN` |
| `NEVER_SEEN`, past deadline | append `CancelSettlement(K)` | append `CancelSettlement(K)` |
| `UNREACHABLE` | stay, backoff (`recordInconclusive`) | stay, backoff (`recordInconclusive`) |

Cancel results follow today's rules: `CANCELLED` → `SETTLEMENT_CANCELLED`,
`ALREADY_SETTLED` → `SETTLEMENT_CONFIRMED`, `ALREADY_REJECTED` →
`SETTLEMENT_REJECTED`, `IN_FLIGHT` / `UNREACHABLE` → backoff.

Cancel stays gated on `NEVER_SEEN` past the deadline, as today: a request
settlement still has (`IN_FLIGHT`) keeps being polled, funds held, and is
logged as past deadline.

Replies in any other state are ignored by the transition table, so duplicate
or stale replies (re-claim after a lost reply, two queries in flight) are
harmless. The one stale reply that is not a no-op, a `NEVER_SEEN` landing in
`SETTLEMENT_SENT`, causes a resend; it is safe because a repeated `POST` is
idempotent (see Mock settlement).

**`next_attempt_at` per state**

| Entered by | `next_attempt_at` |
|---|---|
| `SettlePayment` committed (first send or resend) → `RESERVED_BALANCE` | now + `accept-timeout` |
| `SETTLEMENT_ACCEPTED` → `SETTLEMENT_SENT` | now + `poll-interval` |
| `IN_FLIGHT` in `SETTLEMENT_SENT` | now + `poll-interval` (fixed, no backoff) |
| any entry into `SETTLEMENT_UNKNOWN` | now (`attempts = 0`) |
| inconclusive in `SETTLEMENT_UNKNOWN` or `UNREACHABLE` anywhere | now + backoff (today's formula) |

## Mock settlement

`POST /settlements/{key}` records the request as `IN_FLIGHT` and answers
`202`. `GET` reports the final status once `mock-settlement.resolve-after`
(default 2s) has passed since acceptance; before that, `IN_FLIGHT`. Unknown
key → `NEVER_SEEN`. Cancel keeps its current semantics.

A repeated `POST` for a key settlement already holds, pending or resolved,
is idempotent and answers `202` (author's call, settled after review). The
participant never reads an outcome from the `POST`, so Retry re-posts
(`.77`), resends after `NEVER_SEEN` (`.88`) and the resend caused by a stale
`NEVER_SEEN` reply arriving in `SETTLEMENT_SENT` all map to
`SettlementAccepted`. `HttpSettlementProvider.settle` checks for `202` and no
longer requires a `status` field.

| Cents | Behaviour | What it demonstrates |
|---|---|---|
| default | accept, resolves `SETTLED` | happy path through polling |
| `.66` | accept, resolves `REJECTED` | business rejection arrives by polling and compensates |
| `.77` | accept (recorded), then the `POST` hangs past the client timeout | `SETTLEMENT_UNKNOWN` on timeout; by the first query `resolve-after` has passed, so it answers `SETTLED` and the saga goes straight to `DONE`; timeout is not failure |

The `.77` demo does not pass through the late-acceptance hop
(`SETTLEMENT_UNKNOWN --SETTLEMENT_ACCEPTED--> SETTLEMENT_SENT`); the author
accepted that shortcut. The hop is covered by `TransitionTableTest` and an
IT that holds the mock in `IN_FLIGHT` (e.g. a large `resolve-after` set in
the test).
| `.88` | `503` without recording until queried | query answers `NEVER_SEEN`, saga resends with the same key, then accepted |
| `.99` | two `503`s, then accept | Retry inside one command |

## Persistence

Flyway `V7`:
- Partial index for the claim: `state IN ('RESERVED_BALANCE',
  'SETTLEMENT_SENT', 'SETTLEMENT_UNKNOWN')`. Drop `saga_settlement_sent`.
- Existing rows: `SETTLEMENT_SENT` sagas created under synchronous semantics
  move to `SETTLEMENT_UNKNOWN` with `next_attempt_at = now()`, so a query
  decides them. History rows stay as they are (`RESERVED_BALANCE` remains a
  valid enum value).
- Mock: `mock_settlement` gains whatever it needs to resolve after a delay
  (e.g. `accepted_at`, intended status).

## Configuration

- `reconciliation.stale-after` → `settlement.accept-timeout` (30s).
- New `settlement.poll-interval` (2s).
- `reconciliation.interval` must be ≤ `poll-interval`, so it drops to 1s.
- `reconciliation.lease` stays: a lost reply re-claims the saga after the lease.
- New `mock-settlement.resolve-after` (2s).
- `spring.task.scheduling.pool.size: 2` and its comment: the scheduler no
  longer calls HTTP, so the isolation reason changes. Keep the size, fix the
  comment.

Exact property names are left to the builder.

## What else changes

- `SagaOrchestratorService`: `apply` with one target; new `handle` cases for
  `SettlementAccepted`, `SettlementStatus`, `SettlementCancelResult`; the
  scheduler's per-saga step (timeout or append query).
- Removed: `SettlementStatusGateway`, `InProcessSettlementStatusGateway`,
  `SettlementStatus` / `CancelOutcome` port types (replaced by the message
  enums), `SettlementQueriesUseCase` as used today, `findTimedOut`.
- `ArchitectureTest` stays green with no new exceptions.
- Tests: `TransitionTableTest`, `SagaOrchestratorIT`, `ReconciliationIT`,
  `SagaFlowToSettlementIT`, `SagaEndToEndIT`, `SchedulerIsolationIT`,
  `BalanceCommandListenerIT`, settlement participant tests. One IT per demo
  scenario through Kafka.
- `smoke.sh`: assertions and timings for `.77` and `.88`.
- README: state table, transition diagram, sequence diagrams, timeouts
  table, reconciliation section, mock contract (section 7), computed vs
  mocked.

## Left to the builder

- Whether `IN_FLIGHT` in `SETTLEMENT_UNKNOWN` reuses `SETTLEMENT_ACCEPTED` or
  gets its own trigger name for a clearer history.
- Delete vs keep `SettlementConfirmed` / `SettlementRejected` records.
- Property names; message field names; how the mock stores the pending
  outcome.
- Whether duplicate `IN_FLIGHT` replies in `SETTLEMENT_UNKNOWN` double-count
  `attempts` (acceptable either way).
- Commit split.
