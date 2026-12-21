# Testing

[Back to the README](../README.md)

```bash
./mvnw verify          # unit tests (surefire) + integration tests (failsafe, needs Docker)
./mvnw test            # unit tests only
```

Integration tests use Testcontainers (Postgres 16, Kafka 3.7). No test uses `Thread.sleep` in an assertion: they wait with Awaitility, and time is moved through an injected `MutableClock`. Failure injection (settlement unreachable, dispatcher paused) is a runtime toggle on a bean. Docker Engine 29 dropped the old API versions that earlier Testcontainers clients request, so the project pins Testcontainers 1.21.4 or newer.

## Tests per module

| Module | Unit tests | Integration tests |
|---|---|---|
| `shared` | 22 | none |
| `payment` | 78 | `PaymentServiceIT` |
| `balance` | none | `BalanceServiceIT` |
| `settlement` | 26 | `SettlementServiceIT` |
| `mock-settlement` | none | `MockSettlementServiceIT` |
| `all-in-one` | 9 (`ArchitectureTest`) | 120 |

Each `*ServiceIT` proves that the service starts alone, is healthy and applies exactly its own migrations. Behaviour is tested in `all-in-one`, where all four contexts share one JVM, one Spring context, one database and one broker (each test creates its own account). The test classes named below live there unless they are in a unit test list above. `./mvnw verify` from the root runs everything.

## Architecture and use-case tests

| Test | What it checks |
|---|---|
| `ArchitectureTest` | Domain packages depend only on the JDK and `shared.domain`. Application packages use no adapter technology (Spring web, JDBC and Kafka, Jackson, Resilience4j) and never reference an `adapter` or `config` package of any context. Inbound adapters call use cases only through `port/in` and never touch `port/out`, services or outbound adapters. Only `config` sees `application/service`. Contexts meet only through an outbound adapter calling another context's `port/in`. Every class lives in a ports and adapters package. Nothing outside `mockprovider` depends on it. No cycles between contexts. It runs in `all-in-one`, the only place every module is on one classpath. |
| `StartPaymentServiceTest` | `StartPayment` runs against in-memory fakes with no Spring context: an unknown account is rejected before any saga exists, a replay with the same body returns the original workflow, reuse with a different body is rejected, a reference-quantity boleto is rejected. |
| `StartPaymentIT` | The saga row and the outbox row commit in one transaction (`sagaAndOutboxCommitTogether`). |
| `PaymentRejectionMappingTest` | Every `PaymentRejection` maps to the original HTTP status and reason. |

## Required cases

| # | Required case | Covered by |
|---|---|---|
| 1 | Valid and invalid barcodes, both families, including DV off by one | `BoletoParserTest` (`realBankTitulosParseToSourceValues`, `realArrecadacaoMod10AndMod11Parse`, `rejectsEachFieldDvOffByOne`, `rejectsGeneralDvOffByOne`, `rejectsEachArrecadacaoBlockDvOffByOne`, `rejectsArrecadacaoGeneralDvOffByOne`), `CheckDigitsTest`, `DueDatesTest`, `BoletoControllerTest`, `PaymentApiIT.invalidBoletoReturns422WithReason` |
| 2 | Every legal transition, and rejection of every illegal one | `TransitionTableTest` (`legalTransition`, `everyOtherPairIsIllegal`, `terminalStatesAbsorbEverything`), `SagaFlowToSettlementIT.lateEventOnTerminalSagaIsNoOp` |
| 3 | Compensation fires on rejection and does not fire on timeout | `SagaEndToEndIT.settlementRejectionReleasesOnce`, `SagaEndToEndIT.lostResponseParksThenReconcilesToDoneWithoutReleasing`, `TransitionTableTest.timeoutNeverCompensates`, `SettlePaymentServiceTest.timeoutsRetryThreeTimesThenReportUnknown` |
| 4 | Concurrent duplicate idempotency keys give one saga | `PaymentApiIT.concurrentIdenticalRequestsCreateExactlyOneSaga`, `replaySameKeySameBodyReturns200SameWorkflow`, `replaySameKeyDifferentBodyReturns409` |
| 5 | Parked saga reconciles to `DONE`, to `REJECTED`, and moves to `SETTLEMENT_SENT` on `IN_FLIGHT`. An unaccepted `SettlePayment` times out to `SETTLEMENT_UNKNOWN` | `ReconciliationIT` (`lostResponseReconcilesToDoneAndCaptures`, `queryRejectedMovesToRejectedAndReleases`, `lateAcceptanceInUnknownMovesToSent`, `missingAcceptanceTimesOutToUnknown`), `SagaOrchestratorIT` (`inFlightInUnknownMovesToSent`, `followUpTimesOutReservedBalance`) |
| 6 | Double compensation does not double-credit | `BalanceIT` (`duplicateReleaseCreditsOnceAndRepeatsTheAnswer`, `duplicateCaptureRepeatsTheAnswer`, `capturedReservationCannotBeReleased`, `releasedReservationCannotBeCaptured`), `ReconciliationIT.doubleCompensationDoesNotDoubleCredit` |
| 7 | Duplicate `ReserveBalance` and `SettlePayment` hold funds and settle once | `BalanceIT.duplicateReserveHoldsFundsOnce`, `MockSettlementIT` (`repeatPostOnKnownKeyIsAccepted`, `rejectModeKeepsAnAlreadySettledKey`) |
| 8 | `NEVER_SEEN` before the deadline resends with the same key and reaches `DONE`. A late copy of the original request settles nothing twice | `ReconciliationIT` (`neverSeenResendsSameKeyAndReachesDone`, `resendSkippedWhileSettlePaymentStillUnsent`), `MockSettlementIT` (`repeatPostOnKnownKeyIsAccepted`) |
| 9 | Past the deadline, `NEVER_SEEN`, `cancel`, `REJECTED` with release, and a delayed `settle(K)` cannot pay because K stays cancelled | `ReconciliationIT` (`pastDeadlineNeverSeenCancelsAndReleases`, `delayedSettleAfterCancelIsRejectedAndSagaStaysRejected`), `MockSettlementIT.cancelOfUnknownKeyFencesLaterSettle` |
| 10 | Past the deadline with settlement unreachable, the saga stays parked and funds stay held | `ReconciliationIT.pastDeadlineUnreachableStaysParkedWithFundsHeld` |
| 11 | A lost `ValidateBarcode`/`ReserveBalance` or its reply is resent after the step timeout, and funds are held once | `EarlyStepRecoveryIT` |
| 12 | A lost capture or release, or its reply, is resent until balance confirms | `ReservationFollowUpIT` |

## Other layers

| Layer | Covered by |
|---|---|
| End-to-end saga over real Kafka and Postgres | `SagaEndToEndIT` (`happyPathReachesDoneAndCaptures`, `settlementRejectionReleasesOnce`, `lostResponseParksThenReconcilesToDoneWithoutReleasing`), `SagaFlowToSettlementIT` |
| Outbox failure: broker down then up, rows in order, none lost | `OutboxDispatcherIT` (`brokerOutageThenRecoveryLosesNothing`, `rowsOfOneSagaArePublishedInOrder`, `failedHeadRowBlocksOnlyItsOwnSaga`, `rowBecomesFailedAfterMaxAttempts`, `retriableFailurePastMaxAttemptsStaysPending`, `rolledBackTransactionPublishesNothing`), `OutboxDispatcherTest` |
| Settlement commits but never answers: funds stay held, then `DONE` when it is back | `SagaEndToEndIT.settlementThatNeverAnswersKeepsFundsHeldUntilItIsBack` |
| Retry and circuit breaker | `SettlePaymentServiceTest` (`transientFailureThenAcceptPublishesAccepted`, `openCircuitReportsUnknownWithoutCalling`), `SettlementFollowUpServiceTest` (`queryUnavailablePublishesUnreachable`, `cancelUnavailablePublishesUnreachable`) |
| Mock settlement contract and modes | `MockSettlementIT` |
| Dead-letter topic | `SagaFlowToSettlementIT.undecodableMessageGoesToDlq`, `MessageCodecTest`, `KafkaConfigTest` (transient database failures retry without a time limit) |
| Reservation lifecycle, insufficient funds | `BalanceIT`, `BalanceCommandListenerIT` (`reservesOnlyOnTheReserveCommand`, `reservesExactlyOnceOnTheHappyPath`), `SagaFlowToSettlementIT.insufficientFundsRejectsWithoutReservation` |
| Status endpoint: history, deadline, attempts, resend count | `PaymentApiIT.statusShowsHistoryAndDeadline`, `ReconciliationIT.statusShowsAttemptsResendCountAndDeadline` |
| No PII in logs | `MaskingTest`, `SagaEndToEndIT.logsNeverContainTheFullBarcode`, `BoletoControllerTest.responseNeverExposesFullBarcode` |
| OpenAPI | `OpenApiIT.documentsTheThreeEndpoints`, `MockSettlementServiceIT.swaggerShowsOnlyTheMode` |
| Demo boletos parse to their amounts | `DemoBoletosTest` |
| Context starts against real Postgres and Kafka | `ApplicationContextIT` (all four contexts together), `*ServiceIT` (each service alone) |

The give-up deadline (30 minutes) is not reachable in a live demo, so cases 9 and 10 move the injected clock.

## Stopping a service by hand

With the stack up, stop one service at a time with `docker compose stop <service>`, send the requests from Swagger UI, and bring the service back with `docker compose start <service>`. Use the [R$ 150.00 boleto](demo-data.md#boletos) and a new `Idempotency-Key` per scenario, except where noted.

| # | Scenario | What it proves |
|---|---|---|
| 1 | Balance down at the door | `POST /api/v1/payments` answers `503` `BALANCE_UNAVAILABLE` and stores nothing. After balance is back, the same `Idempotency-Key` gets `202` and the saga reaches `DONE`. |
| 2 | Status survives balance down | The status of a `DONE` saga answers `200` with `reservation: "UNKNOWN"`. |
| 3 | Settlement down mid-saga | The saga rests in `RESERVED_BALANCE` with funds held. Start settlement again within 30s (the accept timeout, after which the saga parks in `SETTLEMENT_UNKNOWN`) and it reaches `DONE`. |
| 4 | Payment killed after accepting the request (`docker compose kill payment` right after the `202`) | The saga recovers through payment's own outbox and the step timeout, and reaches `DONE`. |
| 5 | Settlement provider down | The saga parks in `SETTLEMENT_UNKNOWN` in about 5s, after settlement exhausts its retries and reports the outcome as unknown. The balance does not move while parked. When the provider is back, the saga reaches `DONE` with the reservation `CAPTURED`. |
