# Boleto Payment Saga

Backend that inquires and pays Brazilian boletos. Each payment is an orchestrated saga: validate the barcode, reserve the balance, settle, then capture or release the reserved money.

The main rule: **a settlement call that times out is not a settlement that failed.** On a timeout the money stays reserved and the saga asks settlement what happened before deciding. Only a confirmed rejection or cancellation releases it.

Java 21, Spring Boot 3.3, Kafka, Postgres.

## Run

You only need Docker with Compose v2.

```bash
make up       # build and start everything
make down     # stop (make clean also deletes the data)
```

| Swagger | Use it to |
|---|---|
| [localhost:8080](http://localhost:8080/swagger-ui/index.html) | Inquire a boleto, pay it, check the payment status |
| [localhost:8083](http://localhost:8083/swagger-ui/index.html) | Choose how the settlement mock behaves |

[AKHQ](http://localhost:8084) (`localhost:8084`) shows the Kafka topics, their messages and the consumer groups.

If you ran an older version of this project, run `make clean` once before `make up`.

## Try the scenarios

1. On **8083**, call `PUT /mock-settlement/mode` with the mode of the scenario. It applies to every payment until you change it.
2. On **8080**, call `POST /api/v1/payments` with a new `Idempotency-Key` and this body:
   ```json
   { "code": "34190000090000000000000000000000931380000015000", "payerAccountId": "ACC-001" }
   ```
3. On **8080**, call `GET /api/v1/payments/status` with the `workflowId` you got, until it reaches the final state.

| Scenario | Mode | What happens |
|---|---|---|
| Happy path | `SETTLE` | `DONE`, reservation `CAPTURED` |
| **A.** Settlement confirms a failure | `REJECT` | `REJECTED`, reservation `RELEASED` once |
| **B.** Settlement worked, but the response was lost | `LOSE_RESPONSE` | `SETTLEMENT_UNKNOWN` with the money still `HELD`, then `DONE` after about 9s, once the saga asks settlement |
| **B2.** Settlement worked, but never answers anything | `NO_RESPONSE` | `SETTLEMENT_UNKNOWN` with the money `HELD` and `attempts` growing, for as long as the mode is on. Set it to `SETTLE` and the next query takes it to `DONE` |
| **C.** A message is delivered twice | tests only | No second reservation, settlement or release |
| **D.** Same idempotency key twice | `SETTLE` | Repeat the same `POST`: `202`, then `200` with the same `workflowId` |

Set the mode back to `SETTLE` after A, B and B2. Several `LOSE_RESPONSE` payments in a row can open the [circuit breaker](docs/saga.md#retry-backoff-circuit-breaker), and B then takes longer.

Swagger cannot redeliver a Kafka message (C) or send simultaneous requests (D). These tests do:

| Scenario | Tests |
|---|---|
| A | `SagaEndToEndIT.settlementRejectionReleasesOnce` |
| B | `SagaEndToEndIT.lostResponseParksThenReconcilesToDoneWithoutReleasing` |
| B2 | `SagaEndToEndIT.settlementThatNeverAnswersKeepsFundsHeldUntilItIsBack` |
| C | `BalanceIT.duplicateReserveHoldsFundsOnce`, `BalanceIT.duplicateReleaseCreditsOnceAndRepeatsTheAnswer`, `MockSettlementIT.repeatPostOnKnownKeyIsAccepted`, `SagaOrchestratorIT.duplicateSettledCapturesOnce` |
| D | `PaymentApiIT.concurrentIdenticalRequestsCreateExactlyOneSaga` |

The other accounts and boletos you can use are in [demo data](docs/demo-data.md).

## How it works

```mermaid
flowchart LR
    client([Client]) -->|REST| payment
    payment["payment<br/>API + saga orchestrator"] <-->|Kafka| balance["balance<br/>reserve, capture, release"]
    payment <-->|Kafka| settlement["settlement<br/>retry + circuit breaker"]
    payment -.->|HTTP queries| balance
    settlement -->|HTTP| mock["mock-settlement<br/>fake provider"]
```

- **Only the orchestrator changes the saga state.** `balance` and `settlement` do their work and report back.
- **No message is lost.** Each state change and the message it causes are saved in the same Postgres transaction (transactional outbox).
- **Repeated messages are harmless.** Each consumer recognises work it has already done.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> RECEIVED
    RECEIVED --> VALIDATED: barcode valid
    VALIDATED --> RESERVED_BALANCE: money reserved
    RESERVED_BALANCE --> SETTLEMENT_SENT: request accepted
    RESERVED_BALANCE --> SETTLEMENT_UNKNOWN: no answer
    SETTLEMENT_SENT --> DONE: settled
    SETTLEMENT_SENT --> REJECTED: rejected
    SETTLEMENT_UNKNOWN --> DONE: query says settled
    SETTLEMENT_UNKNOWN --> REJECTED: query says rejected
    DONE --> [*]
    REJECTED --> [*]
```

This is the short version. [saga.md](docs/saga.md#transitions) has every transition.

The settlement provider, the account balances and the beneficiário registry are mocked. Barcode check digits, amount and due date are computed for real.

## Tests

```bash
make test      # unit tests
make verify    # unit and integration tests (needs Docker)
```

Both run on the host and need Java 21.

## Read more

| Document | What is in it |
|---|---|
| [Demo data](docs/demo-data.md) | Accounts and boletos to use in the demo |
| [API](docs/api.md) | Requests, responses and error codes |
| [Architecture](docs/architecture.md) | Modules, contexts, Kafka topics, what was left out |
| [The saga](docs/saga.md) | States, transitions, timeouts, reconciliation, idempotency, sequence diagrams |
| [Outbox](docs/outbox.md) | How messages are published without being lost |
| [Mocks](docs/mocks.md) | What is mocked, the contracts and the assumptions |
| [Boleto validation](docs/boleto-validation.md) | Check-digit rules and their sources |
| [Testing](docs/testing.md) | Which test covers what, and how to stop services by hand |
