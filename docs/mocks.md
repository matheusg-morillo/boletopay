# What is computed, what is mocked

[Back to the README](../README.md)

The brief asks for this boundary to be surfaced, so it is stated here as a contract.

## Genuinely computed from input

| Datum | How |
|---|---|
| Input normalisation | Strip spaces, dots, hyphens; reject non-digits; length must be 44, 47, or 48 |
| Family detection | Position 1 == `8` ⇒ arrecadação/convênio; otherwise bank título |
| **All verifying digits** | Modulo 10 and modulo 11 per family (see [boleto-validation.md](boleto-validation.md)) |
| Linha digitável ⇄ barcode conversion | Field reordering per FEBRABAN layout |
| **Amount** | Barcode positions 10–19 (bank título) or 5–15 (arrecadação with an effective amount), in centavos |
| **Due date** (bank título only) | Positions 6–9 date factor + base date |
| Bank code, currency code | Positions 1–3, 4 |

## Mocked

| Datum | Why it cannot be computed | How it is mocked |
|---|---|---|
| **Beneficiário** (name/document) | Not encoded in the barcode. Requires a bank registry (CIP/SPB) lookup. | Deterministic pseudo-data derived from the bank code, so repeated calls are stable |
| **Payer balance** | No real account exists | DB account and reservation tables seeded at startup |
| **Settlement outcome** | No real settlement network | Mock settlement service (`MockSettlementController` and `MockSettlementStore`) driven by its [mode](#settlement-service) |

## Deliberately absent

| Datum | Why |
|---|---|
| **Due date for arrecadação** | Arrecadação barcodes genuinely do not carry one. Returned as `dueDate: {"value": null, "source": "NOT_AVAILABLE", "reason": ...}` with an explicit reason, rather than inventing a plausible date. |

> **Design note.** Returning `null` with a reason instead of a fabricated
> date is a deliberate choice. A fabricated date is indistinguishable from a
> computed one, which violates the *hidden mocking* anti-goal.

Three things are mocked: the settlement service, the beneficiário registry and the payer balance. Each subsection says why, gives the contract, and lists what the code assumes about the real system.

## Settlement service

**Why it is mocked.** There is no real settlement network to call. The mock is a real HTTP service, the `mock-settlement` module (port 8083 in compose), mounted at `/mock-settlement` so the client uses real sockets, real read timeouts and real 5xx responses rather than a stubbed method call. Its state lives in its own Postgres database `mocksettlement` (table `mock_settlement`), and every operation is its own transaction, so `settle` and `cancel` for the same key are linearizable: both insert with `ON CONFLICT DO NOTHING` and then read the row, and whichever commits first wins. A `POST` stores the request as `IN_FLIGHT` together with the outcome it will resolve to. A `GET` or a cancel first resolves a row once `mock-settlement.resolve-after` (2s) has passed since acceptance.

**Contract.** Three operations, all addressed by the settlement key `K = stl-{sagaId}`. The provider adapter (`HttpSettlementProvider`) uses a 1s connect timeout and a 2s read timeout. A timeout, a connection failure, a 4xx or 5xx, a `POST` that does not answer `202`, or a query or cancel body that does not decode or has no `status` is a transport failure (`SettlementUnavailableException`): it is retried and it counts against the circuit breaker. The client treats any answer to `POST /settlements/{key}` other than `202`, including other 2xx, as unavailable, so it is retried, counts against the circuit breaker, and the saga falls back to a query. The `POST` never carries an outcome. A rejection is a business answer that arrives later, as `REJECTED` from a query, and is never retried.

| Operation | Request | Response | Meaning |
|---|---|---|---|
| `settle` | `POST /mock-settlement/settlements/{key}` with `{"amountCents": 15000}` | `202` with no body | I have your request, the outcome is read later. A repeated `POST` for a key settlement already holds, pending, resolved or cancelled, is idempotent and answers `202` again. |
| `query` | `GET /mock-settlement/settlements/{key}` | `200 {"status": ...}` with `SETTLED`, `REJECTED`, `IN_FLIGHT` or `NEVER_SEEN` | What does settlement know about this key right now. `IN_FLIGHT` until `resolve-after` has passed since acceptance, then the final status. A cancelled key is reported as `REJECTED`. |
| `cancel` | `POST /mock-settlement/settlements/{key}/cancel` | `200 {"status": ...}` with `CANCELLED`, `ALREADY_SETTLED`, `ALREADY_REJECTED` or `IN_FLIGHT` | Never execute this key from now on, unless it was already handled. |

`IN_FLIGHT` is what a query answers during the `resolve-after` window, and the saga handles it: polled again in `SETTLEMENT_SENT`, `SETTLEMENT_ACCEPTED` in `SETTLEMENT_UNKNOWN`. The repeated-`POST` rule is what makes every resend safe: Retry re-posting after a timeout, the resend after `NEVER_SEEN` and the resend caused by a stale `NEVER_SEEN` reply all end in `SettlementAccepted`. The tests hold a row in `IN_FLIGHT` with no outcome to cover the case where it never resolves.

**Modes.** `PUT /mock-settlement/mode?mode=...` is a demo control, not part of the contract above, and the only endpoint of the mock shown in its Swagger UI. The mode is global, kept in memory and starts as `SETTLE`. The mock hang is 5s by default (`mock-settlement.hang`), longer than the 2s client timeout.

| Mode | `settle(K)` behaviour in the mock |
|---|---|
| `SETTLE` | Records K as `IN_FLIGHT`, answers `202`, resolves to `SETTLED` |
| `REJECT` | Records K as `IN_FLIGHT`, answers `202`, resolves to `REJECTED` |
| `LOSE_RESPONSE` | Records K and resolves to `SETTLED`, then sleeps past the client timeout before answering. By the first query `resolve-after` has passed, so the answer is `SETTLED` and the saga goes straight from `SETTLEMENT_UNKNOWN` to `DONE`. |
| `NO_RESPONSE` | Records K and resolves to `SETTLED`, like `LOSE_RESPONSE`, but `query` and `cancel` also sleep past the client timeout. The saga stays in `SETTLEMENT_UNKNOWN` with the funds held until the mode changes. |

The outcome is read from the mode when K is first recorded. Changing the mode later does not change the outcome of K, only whether calls are answered. The demo does not pass through the late-acceptance hop (`SETTLEMENT_UNKNOWN` to `SETTLEMENT_SENT`). `TransitionTableTest` and `ReconciliationIT.lateAcceptanceInUnknownMovesToSent` cover it.

**Assumptions.** The saga is correct against a settlement provider that meets these requirements. Each is a requirement a real provider would have to satisfy.

- It accepts a client-minted idempotency key (our settlement key `stl-{sagaId}`) on `settle`, acknowledges it with `202`, and executes each key at most once, however many times it is sent. A repeated request for a known key is acknowledged again.
- It offers query by that key, and the answer is durable and authoritative. `NEVER_SEEN` means no request with that key has reached it so far.
- It offers cancel by key, atomic with `settle` for the same key, and a cancelled key is rejected forever.
- A business rejection is an explicit answer to a query, distinguishable from a transport failure (timeout or 5xx).
- It retains key records for at least the settlement window (30 minutes).
- Settlement is all-or-nothing per key. There are no partial amounts.

**If a real provider lacks one of these.** Without query we cannot reconcile, and parked sagas need manual resolution. Without cancel we can never safely refund after the deadline. Without an idempotency key, retries risk paying twice.

## Beneficiário registry

**Why it is mocked.** The beneficiário (name and document) is not encoded in a barcode. Resolving it needs a registry lookup (CIP/SPB), and no such system is available.

**Contract.** In-process, `MockBeneficiarioRegistry implements BeneficiarioRegistry`:

```java
Beneficiario resolve(ParsedBoleto boleto);   // record Beneficiario(String name, String document)
```

The inquiry response marks the result with `"source": "MOCKED"` and masks the document to its last four digits.

**Assumptions.** In reality this is a CIP/SPB lookup. The mock returns deterministic pseudo-data derived from the bank code (bank título) or the segment (arrecadação), so repeated calls are stable and none of it is real. The failure modes of a real registry (unavailable, boleto not registered) are not modelled.

## Payer balance

**Why it is mocked.** No real account system exists. The balance context owns two tables in its own database, `account` and `reservation`, seeded by Flyway with `ACC-001` and `ACC-002`.

**Contract.** Reserve, capture and release per saga, applied by the balance context (`ReserveBalance`, `CaptureReservation`, `ReleaseReservation`):

| Operation | Effect |
|---|---|
| Reserve | Debits the amount from the account and creates a `HELD` reservation, unique per saga id. A duplicate command re-emits `BalanceReserved` for the existing reservation. If the balance is too low, records a `DECLINED` row (no funds move) and emits `InsufficientFunds`. A duplicate of a declined command emits `InsufficientFunds` again without touching the balance, even if the balance rose in between. |
| Capture | `HELD` to `CAPTURED`. The money stays debited. Idempotent. |
| Release | `HELD` to `RELEASED`, crediting the account back. Idempotent. |

A reservation ends in exactly one of `CAPTURED` or `RELEASED`, and one cannot be moved to the other.

**Assumptions.** Single currency (BRL). No overdraft (`balance_cents >= 0` is a table constraint). The available balance is the stored balance, because holds are debited at reservation time. The seeded accounts are the only ones.

## Infrastructure assumptions

- Kafka gives at-least-once delivery and per-key ordering. Every consumer is idempotent.
- Postgres is the single source of truth, and its transactions are what make state change and outbox row atomic.
- The clock is trusted. Deadline arithmetic (give-up deadline, backoff, accept timeout) uses one injected `java.time.Clock`, and SQL receives `now` as a parameter.
