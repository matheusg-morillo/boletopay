# Ports and adapters layout

Date: 2026-12-15. Supersedes the package layout (section 6) and dependency
rules of `2026-12-14-hexagonal-ddd-refactor-design.md`. Bounded contexts,
use-case behaviour, messaging and persistence stay as they are.

## Intent

The current layout is DDD-shaped (`domain` / `application` / `infrastructure`)
with ports spread across three places and no inbound ports. It does not
reflect how the author designs services, so the author cannot defend it as
their own. The layout must express the author's model:

- The outside world lives in `adapter`, isolated from the application.
- Adapters reach the application only through ports.
- Inbound ports are use-case interfaces. Outbound ports are interfaces the
  application needs; `adapter/out` implements them.

## Goals, non-goals, anti-goals

**Goals**
- Every context has the same shape: `domain`, `application/port/in`,
  `application/port/out`, `application/service`, `adapter/in`, `adapter/out`,
  `config`.
- Controllers, listeners and schedulers depend only on `port/in` interfaces.
- `ArchitectureTest` enforces the layout, so it cannot drift.

**Non-goals**
- No behaviour change. Integration and unit test assertions stay unchanged.
- No change to bounded contexts, topics, schema or the saga.

**Anti-goals**
- Exceptions to the rule that someone has to explain away (a controller
  reaching a service, an adapter reaching another context's service).

## Approaches

| | Approach | Trade-off | Decision |
|---|---|---|---|
| A | Use-case interfaces in `port/in`, implemented in `application/service` | About a dozen interface/implementation pairs, mostly single-implementation; the rule holds with no exceptions | **Chosen by the author** |
| B | No inbound ports; adapters call concrete use-case classes | Less code; a controller depends on an application implementation, which breaks "only through ports" | Rejected |

## Layout (per context)

```
<context>/
├── domain              pure model, no ports
├── application
│   ├── port
│   │   ├── in          XxxUseCase interfaces
│   │   └── out         repositories, gateways, providers, publishers (interfaces)
│   └── service         XxxService implements XxxUseCase
├── adapter
│   ├── in              web, messaging, scheduling
│   └── out             persistence, other contexts, external HTTP
└── config              Spring @Configuration and @ConfigurationProperties
```

Mapping of today's code:

- **payment**
  - `port/in`: one use case per current class: `StartPayment`, `InquireBoleto`,
    `GetPaymentStatus`, `ValidateBarcode`, `SagaOrchestrator`,
    `ReconcileSettlements`.
  - `port/out`: `SagaRepository` and `IdempotencyRepository` (out of
    `domain.saga`), plus `AccountDirectory`, `ReservationStatusQuery`,
    `SettlementStatusGateway` and `BeneficiarioRegistry`.
  - `adapter/in`: `web`, `messaging`, `scheduling`.
  - `adapter/out`: `persistence` (JPA), `balance` (`InProcessAccountDirectory`,
    `InProcessReservationStatusQuery`), `settlement`
    (`InProcessSettlementStatusGateway`), `MockBeneficiarioRegistry`.
- **balance**
  - `port/in`: `ReserveBalance`, `ReleaseReservation`, `CaptureReservation`,
    `BalanceQueries`.
  - `port/out`: `AccountRepository`, `ReservationRepository` (out of `domain`).
  - `adapter/in`: messaging. `adapter/out`: persistence.
- **settlement**
  - `port/in`: `SettlePayment`, `SettlementQueries`.
  - `port/out`: `SettlementProvider`, `CallProtection`.
  - `adapter/in`: messaging. `adapter/out`: `HttpSettlementProvider`, resilience.
- **shared**
  - `application/port/out`: `EventPublisher`.
  - `adapter/out`: outbox.
  - `adapter/kafka`: codec and config, used by both directions.
  - `domain` and `messaging` (the message contract) stay.
- **mockprovider**: unchanged. It plays the external system.

## Decisions

Author's:
- Inbound ports are use-case interfaces; controllers depend on them only.
- Outbound ports are interfaces; `adapter/out` implements them.

Proposed by Claude and accepted with the design:
- Repository interfaces move from `domain` to `port/out`.
- Naming: `XxxUseCase` for the port, `XxxService` for the implementation.
- Cross-context calls go through ports at both ends: payment's
  `adapter/out/balance` implements a payment `port/out` and calls a balance
  `port/in`.
- `ArchitectureTest` rules:
  - `domain` imports nothing outside itself and `shared.domain`.
  - `application` never imports `adapter` or `config`.
  - `adapter/in` uses only `port/in` from the application.
  - Only `config` sees `service` and `adapter` implementations.
  - Between contexts only `adapter/out` crosses, and only into the other
    context's `port/in`.
- Tests move with the class they test and call through the `UseCase`
  interface. Use-case tests construct the `Service` directly.
- One green commit per context, then README and the architecture rules.

## Left to the builder

- Exact use-case method names, and whether a multi-operation class such as
  `SagaOrchestrator` gets one interface or a few narrower ones. Default: one
  interface per current class.
- Where Spring stereotypes go. Services are wired in `config` where they are
  today, and keep `@Component` where they already have it.
- Wording of the README package map.
