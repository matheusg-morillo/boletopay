# Asynchronous Settlement Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Settlement accepts requests asynchronously (`202`), and the orchestrator polls it through commands to a stateless participant, so every saga transition has one target state.

**Architecture:** `SettlementAccepted` drives `RESERVED_BALANCE → SETTLEMENT_SENT`. One payment scheduler claims due sagas in `RESERVED_BALANCE`, `SETTLEMENT_SENT` and `SETTLEMENT_UNKNOWN` and either times them out or appends `QuerySettlement`. Replies (`SettlementStatus`, `SettlementCancelResult`) come back as events. Payment no longer calls settlement synchronously.

**Tech Stack:** Java 21, Spring Boot 3.3, Spring Kafka, Postgres 16, Flyway, Resilience4j, JUnit 5, AssertJ, Awaitility, Testcontainers.

**Spec:** `docs/superpowers/specs/2026-12-16-async-settlement-design.md`

## Global Constraints

- Every `TransitionTable` entry has exactly one target state. No `path`, no loop in `apply`.
- No path releases funds on a timeout. Only `SETTLEMENT_REJECTED` or `SETTLEMENT_CANCELLED` carry `RELEASE_RESERVATION`.
- The settlement participant keeps no state of its own (no table, no scheduler).
- The payment scheduler makes no HTTP calls.
- Defaults: `saga.accept-timeout` 30s, `saga.poll-interval` 2s, `reconciliation.interval` 1s, `reconciliation.lease` 30s (unchanged), `mock-settlement.resolve-after` 2s.
- A repeated `POST /settlements/{key}` on a known key (pending or resolved) answers `202`.
- Cancel is sent only on `NEVER_SEEN` past `deadline_at`. `IN_FLIGHT` past the deadline keeps polling with funds held.
- `ArchitectureTest` stays green with no new exceptions.
- Commit style: `<context>: <imperative summary>`, body wrapped at 80, ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Tasks 2 to 6 change one behaviour end to end. Each task runs its listed tests. The Kafka-driven ITs (`SagaEndToEndIT`, `ReconciliationIT`, `SagaFlowToSettlementIT`, `BalanceCommandListenerIT`) are expected red from Task 2 until Task 7, which makes `./mvnw verify` green.

## Review Focus

1. **Lost reply or paused outbox:** a re-claimed saga must not pile up `QuerySettlement` rows. One unsent query per saga at most (test in Task 3).
2. **Duplicate `SettlementStatus(SETTLED)`:** the second one is ignored, so there is exactly one `CaptureReservation` (test in Task 3).
3. **Late `SettlementAccepted` after the accept timeout:** the saga is already in `SETTLEMENT_UNKNOWN`, the late event moves it to `SETTLEMENT_SENT` and does not resend (test in Task 3).
4. **Settlement unreachable while polling `SETTLEMENT_SENT`:** `UNREACHABLE` backs off and increments `attempts`. The saga never waits only on the 30s lease, and never compensates (test in Task 3).
5. **`IN_FLIGHT` past the deadline:** keeps polling, no `CancelSettlement`, reservation stays `HELD` (test in Task 3).

---

### Task 1: Settlement messages

**Files:**
- Modify: `src/main/java/com/boletopay/shared/messaging/SagaMessage.java`
- Modify: `src/main/java/com/boletopay/shared/messaging/Topics.java`
- Test: `src/test/java/com/boletopay/shared/adapter/kafka/MessageCodecTest.java`

**Interfaces:**
- Produces:
  - `record QuerySettlement(UUID sagaId, String settlementKey) implements Command`
  - `record CancelSettlement(UUID sagaId, String settlementKey) implements Command`
  - `record SettlementAccepted(UUID sagaId) implements Event`
  - `record SettlementStatus(UUID sagaId, Status status) implements Event` with nested `enum Status { SETTLED, REJECTED, IN_FLIGHT, NEVER_SEEN, UNREACHABLE }`
  - `record SettlementCancelResult(UUID sagaId, Outcome outcome) implements Event` with nested `enum Outcome { CANCELLED, ALREADY_SETTLED, ALREADY_REJECTED, IN_FLIGHT, UNREACHABLE }`
  - `Topics.of` routes `SettlePayment`, `QuerySettlement` and `CancelSettlement` to `settlement.commands`.
  - `SettlementConfirmed` and `SettlementRejected` are deleted in Task 5, not here, so the build stays green.

- [ ] **Step 1: Write the failing tests** in `MessageCodecTest`

```java
@Test
void newSettlementMessagesRoundTrip() {
    UUID id = UUID.randomUUID();
    for (SagaMessage m : List.of(
            new SagaMessage.QuerySettlement(id, "stl-" + id),
            new SagaMessage.CancelSettlement(id, "stl-" + id),
            new SagaMessage.SettlementAccepted(id),
            new SagaMessage.SettlementStatus(id, SagaMessage.SettlementStatus.Status.IN_FLIGHT),
            new SagaMessage.SettlementCancelResult(id, SagaMessage.SettlementCancelResult.Outcome.ALREADY_SETTLED))) {
        assertThat(codec.decode(codec.encode(m))).isEqualTo(m);
    }
}

@Test
void settlementCommandsGoToSettlementTopic() {
    UUID id = UUID.randomUUID();
    assertThat(Topics.of(new SagaMessage.QuerySettlement(id, "k"))).isEqualTo(Topics.SETTLEMENT_COMMANDS);
    assertThat(Topics.of(new SagaMessage.CancelSettlement(id, "k"))).isEqualTo(Topics.SETTLEMENT_COMMANDS);
    assertThat(Topics.of(new SagaMessage.SettlementAccepted(id))).isEqualTo(Topics.PAYMENT_EVENTS);
}
```

- [ ] **Step 2: Run, expect a compile failure**

Run: `./mvnw -q test -Dtest=MessageCodecTest`
Expected: FAIL, `cannot find symbol QuerySettlement`

- [ ] **Step 3: Add the five records with `@JsonSubTypes` names equal to the simple class names, and the `Topics.of` cases**

- [ ] **Step 4: Run, expect PASS**

Run: `./mvnw -q test -Dtest=MessageCodecTest`

- [ ] **Step 5: Commit** `shared: add settlement query, cancel and acceptance messages`

---

### Task 2: One target per transition

**Files:**
- Modify: `src/main/java/com/boletopay/payment/domain/saga/Transition.java`
- Modify: `src/main/java/com/boletopay/payment/domain/saga/Trigger.java`
- Modify: `src/main/java/com/boletopay/payment/domain/saga/TransitionTable.java`
- Modify: `src/main/java/com/boletopay/payment/application/service/SagaOrchestratorService.java` (`apply`, constructor)
- Modify: `src/main/java/com/boletopay/payment/config/SagaProperties.java`, `ReconciliationProperties.java`, `PaymentConfig.java`
- Test: `src/test/java/com/boletopay/payment/domain/saga/TransitionTableTest.java`, `src/test/java/com/boletopay/payment/application/service/SagaOrchestratorIT.java`, `StartPaymentServiceTest.java`

**Interfaces:**
- Produces:
  - `record Transition(SagaState to, Effect effect, String reason)`
  - `Trigger.SETTLEMENT_ACCEPTED`
  - `SagaProperties(Duration settlementWindow, Duration acceptTimeout, Duration pollInterval)` with defaults `30m`, `30s`, `2s` (`saga.accept-timeout`, `saga.poll-interval`)
  - `ReconciliationProperties(boolean enabled, Duration interval, Duration lease, int batch)`: `staleAfter` removed, `interval` default `1s`
  - `SagaOrchestratorService(SagaRepository, IdempotencyRepository, EventPublisher, Duration settlementWindow, Duration acceptTimeout, Duration pollInterval, Clock)`

- [ ] **Step 1: Rewrite `TransitionTableTest.legal()`** to the spec's table, with `SagaState to` in place of `List<SagaState> path`:

```java
Arguments.of(VALIDATED, BALANCE_RESERVED, RESERVED_BALANCE, SETTLE_PAYMENT, null),
Arguments.of(RESERVED_BALANCE, SETTLEMENT_ACCEPTED, SETTLEMENT_SENT, null, null),
Arguments.of(RESERVED_BALANCE, SETTLEMENT_OUTCOME_UNKNOWN, SETTLEMENT_UNKNOWN, null, null),
Arguments.of(RESERVED_BALANCE, SETTLEMENT_TIMED_OUT, SETTLEMENT_UNKNOWN, null, null),
Arguments.of(SETTLEMENT_SENT, SETTLEMENT_CONFIRMED, DONE, CAPTURE_RESERVATION, null),
Arguments.of(SETTLEMENT_SENT, SETTLEMENT_REJECTED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_REJECTED"),
Arguments.of(SETTLEMENT_SENT, SETTLEMENT_NOT_SEEN, RESERVED_BALANCE, SETTLE_PAYMENT, null),
Arguments.of(SETTLEMENT_SENT, SETTLEMENT_CANCELLED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_ABANDONED"),
Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_CONFIRMED, DONE, CAPTURE_RESERVATION, null),
Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_REJECTED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_REJECTED"),
Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_NOT_SEEN, RESERVED_BALANCE, SETTLE_PAYMENT, null),
Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_ACCEPTED, SETTLEMENT_SENT, null, null),
Arguments.of(SETTLEMENT_UNKNOWN, SETTLEMENT_CANCELLED, REJECTED, RELEASE_RESERVATION, "SETTLEMENT_ABANDONED")
```

  plus the two `RECEIVED` rows and `VALIDATED/INSUFFICIENT_FUNDS`, unchanged. Change `timeoutNeverCompensates` to assert a null effect for `RESERVED_BALANCE/SETTLEMENT_OUTCOME_UNKNOWN` and `RESERVED_BALANCE/SETTLEMENT_TIMED_OUT`.

- [ ] **Step 2: Rewrite `SagaOrchestratorIT.sentSettlementWaitsStaleAfterThenTimesOutToUnknown`** as `acceptanceTimeoutAndResendFollowOneStepEach`. Insert a `VALIDATED` saga, pause the poller, then assert:
  - after `apply(BALANCE_RESERVED)`: state `RESERVED_BALANCE`, key `stl-<id>`, `nextAttemptAt == now + 30s`, history's last row is `VALIDATED → RESERVED_BALANCE`
  - after `apply(SETTLEMENT_ACCEPTED)`: state `SETTLEMENT_SENT`, `nextAttemptAt == now + 2s`
  - a second saga: after `apply(BALANCE_RESERVED)` then `advance(40s)` then `apply(SETTLEMENT_TIMED_OUT)`: state `SETTLEMENT_UNKNOWN`, `nextAttemptAt == now`, `attempts == 0`. Then `apply(SETTLEMENT_NOT_SEEN)`: state `RESERVED_BALANCE`, `resendCount == 1`, `nextAttemptAt == now + 30s`.

  Fix `StartPaymentServiceTest` for the new constructor.

- [ ] **Step 3: Run, expect FAIL**

Run: `./mvnw -q verify -Dtest=TransitionTableTest,StartPaymentServiceTest -Dit.test=SagaOrchestratorIT -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compile failure on `Transition` / `SETTLEMENT_ACCEPTED`

- [ ] **Step 4: Implement**
  - `Transition` with `to`, and `TransitionTable` per Step 1.
  - In `apply`, record one transition `from → t.to()`.
  - `next_attempt_at` rules: `Effect.SETTLE_PAYMENT` sets `now + acceptTimeout`. Entering `SETTLEMENT_SENT` via `SETTLEMENT_ACCEPTED` sets `now + pollInterval`. Entering `SETTLEMENT_UNKNOWN` sets `now` and `attempts = 0`.
  - Wire the properties in `PaymentConfig`. Remove `reconciliation.stale-after` from `application.yml` and the test profile if present.

- [ ] **Step 5: Run Step 3's command, expect PASS**

- [ ] **Step 6: Commit** `payment: give every saga transition a single target state`

---

### Task 3: Orchestrator handles settlement replies and the follow-up step

**Files:**
- Modify: `src/main/java/com/boletopay/payment/application/service/SagaOrchestratorService.java`
- Test: `src/test/java/com/boletopay/payment/application/service/SagaOrchestratorIT.java`

**Interfaces:**
- Consumes: Task 1 messages, Task 2 `SETTLEMENT_ACCEPTED`.
- Produces:
  - `@Transactional public void followUp(UUID sagaId)`: locks the row. `RESERVED_BALANCE` applies `SETTLEMENT_TIMED_OUT`. `SETTLEMENT_SENT` and `SETTLEMENT_UNKNOWN` append `QuerySettlement(id, key)` unless `outbox.hasUnsent(id, "QuerySettlement")`. Any other state is a no-op.
  - `handle(SagaMessage)` new cases: `SettlementAccepted` applies `SETTLEMENT_ACCEPTED`. `SettlementStatus` and `SettlementCancelResult` are mapped per the spec's "Handling replies" table.
  - `recordInconclusive(UUID)` now acts in `SETTLEMENT_SENT` and `SETTLEMENT_UNKNOWN` (today's backoff formula, `attempts + 1`).
  - `IN_FLIGHT` in `SETTLEMENT_SENT`: `next_attempt_at = now + pollInterval`, `attempts` unchanged. `IN_FLIGHT` in `SETTLEMENT_UNKNOWN` applies `SETTLEMENT_ACCEPTED`.
  - `NEVER_SEEN` with `now >= deadline_at` appends `CancelSettlement(id, key)` unless `hasUnsent(id, "CancelSettlement")`. Before the deadline it applies `SETTLEMENT_NOT_SEEN`, logging at error level when the state was `SETTLEMENT_SENT`.
  - Cancel outcomes: `CANCELLED` applies `SETTLEMENT_CANCELLED`, `ALREADY_SETTLED` applies `SETTLEMENT_CONFIRMED`, `ALREADY_REJECTED` applies `SETTLEMENT_REJECTED`, `IN_FLIGHT` and `UNREACHABLE` call `recordInconclusive`.
  - Replies in a state the table rejects are ignored and logged at info level, as `apply` does today.

- [ ] **Step 1: Write the failing tests** in `SagaOrchestratorIT` (sagas inserted directly, poller paused). Each test asserts saga state, `lastTrigger`, `next_attempt_at`, and outbox rows by `message_type` for the saga:
  - `followUpTimesOutReservedBalance`: `RESERVED_BALANCE` and `followUp` gives `SETTLEMENT_UNKNOWN`, `SETTLEMENT_TIMED_OUT`, no `ReleaseReservation` row.
  - `followUpQueriesOncePerUnsentQuery`: `SETTLEMENT_SENT` and `followUp` twice gives exactly one `QuerySettlement` row. *(Review Focus 1)*
  - `inFlightInSentReschedulesByPollInterval`: `next_attempt_at == now + 2s`, `attempts` unchanged.
  - `inFlightInUnknownMovesToSent`: `SETTLEMENT_SENT`, `lastTrigger == SETTLEMENT_ACCEPTED`, no new `SettlePayment` row.
  - `duplicateSettledCapturesOnce`: `handle(SettlementStatus SETTLED)` twice gives `DONE` and one `CaptureReservation` row. *(Review Focus 2)*
  - `lateAcceptanceAfterTimeoutDoesNotResend`: `RESERVED_BALANCE`, then `followUp` (timeout), then `handle(SettlementAccepted)` gives `SETTLEMENT_SENT`. The `SettlePayment` row count is unchanged. *(Review Focus 3)*
  - `unreachableInSentBacksOff`: `attempts == 1`, `next_attempt_at == now + 10s` (today's formula for `attempts = 1`), state still `SETTLEMENT_SENT`, no release. *(Review Focus 4)*
  - `neverSeenPastDeadlineSendsCancel`: `deadline_at` in the past, `SETTLEMENT_UNKNOWN`, `NEVER_SEEN` gives one `CancelSettlement` row and no state change.
  - `inFlightPastDeadlineKeepsPolling`: `deadline_at` in the past, `SETTLEMENT_SENT`, `IN_FLIGHT` gives no `CancelSettlement`, still `SETTLEMENT_SENT`. *(Review Focus 5)*
  - `cancelOutcomesMapToTerminalStates`: parameterized over the four outcomes and the expected state and reason.

- [ ] **Step 2: Run, expect FAIL**

Run: `./mvnw -q verify -Dit.test=SagaOrchestratorIT -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`

- [ ] **Step 3: Implement** the produced methods. Keep `handle` a single switch. The deadline check lives in the `SettlementStatus` handler, not in the transition table.

- [ ] **Step 4: Run Step 2's command, expect PASS**

- [ ] **Step 5: Commit** `payment: drive settlement follow-up from replies to queries`

---

### Task 4: Scheduler only claims and follows up

**Files:**
- Modify: `src/main/java/com/boletopay/payment/application/service/ReconcileSettlementsService.java`
- Modify: `src/main/java/com/boletopay/payment/application/port/in/ReconcileSettlementsUseCase.java` (javadoc)
- Modify: `src/main/java/com/boletopay/payment/application/port/out/SagaRepository.java`, `adapter/out/persistence/JpaSagaRepository.java`, `SpringDataSagaRepository.java`
- Modify: `src/main/java/com/boletopay/payment/config/PaymentConfig.java`
- Delete: `payment/application/port/out/SettlementStatusGateway.java`, `SettlementStatus.java`, `CancelOutcome.java`, `SettlementUnreachableException.java`, `payment/adapter/out/settlement/InProcessSettlementStatusGateway.java`
- Create: `src/main/resources/db/migration/V7__async_settlement.sql`
- Modify: `src/main/resources/application.yml` (scheduling pool comment)
- Delete: `src/test/java/com/boletopay/payment/adapter/in/scheduling/SchedulerIsolationIT.java`
- Test: `src/test/java/com/boletopay/payment/application/service/SchedulerClaimIT.java` (new)

**Interfaces:**
- Consumes: `SagaOrchestratorService.followUp(UUID)` from Task 3.
- Produces:
  - `ReconcileSettlementsService(SagaRepository sagas, SagaOrchestratorService orchestrator, Settings settings, Clock clock)`. `runOnce()` claims and calls `followUp` per saga, catching and logging `RuntimeException` per saga. It returns the number claimed.
  - `SagaRepository.claimDue(Instant now, Duration lease, int limit)` claims `state IN ('RESERVED_BALANCE','SETTLEMENT_SENT','SETTLEMENT_UNKNOWN')`. `findTimedOut` and `findIdsDue` are removed.

- [ ] **Step 1: Write `SchedulerClaimIT`**
  - `claimsEveryWaitingState`: insert one saga in each of `RESERVED_BALANCE`, `SETTLEMENT_SENT` and `SETTLEMENT_UNKNOWN` with `next_attempt_at` in the past, plus one `VALIDATED`. Pause the poller and run `runOnce` until it returns 0. Expected: the `RESERVED_BALANCE` saga is `SETTLEMENT_UNKNOWN`. The other two waiting sagas have one `QuerySettlement` row each. The `VALIDATED` saga is untouched.
  - `noHttpCallsDuringRunOnce`: with `faults.unreachable` set, `runOnce` completes and `faults.queryCallsByKey` stays empty.

- [ ] **Step 2: Run, expect FAIL**

Run: `./mvnw -q verify -Dit.test=SchedulerClaimIT -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`

- [ ] **Step 3: Write `V7__async_settlement.sql`**

```sql
-- Settlement is asynchronous: RESERVED_BALANCE waits for acceptance, SETTLEMENT_SENT is polled, and
-- SETTLEMENT_UNKNOWN is reconciled. One partial index serves the scheduler's claim.
DROP INDEX saga_settlement_sent;
DROP INDEX saga_reconcilable;
CREATE INDEX saga_reconcilable ON saga (next_attempt_at)
  WHERE state IN ('RESERVED_BALANCE', 'SETTLEMENT_SENT', 'SETTLEMENT_UNKNOWN');
-- SETTLEMENT_SENT used to mean "command committed". Under the new meaning ("settlement has it") that is not
-- known for these rows, so a query decides.
UPDATE saga SET state = 'SETTLEMENT_UNKNOWN', next_attempt_at = now() WHERE state = 'SETTLEMENT_SENT';
```

- [ ] **Step 4: Implement** the produced interfaces and delete the gateway types. Replace the `application.yml` pool comment with: the outbox dispatcher and the scheduler each get a thread, so a large claim batch does not delay publishing.

- [ ] **Step 5: Run Step 2's command and `./mvnw -q test -Dtest=ArchitectureTest`, expect PASS**

- [ ] **Step 6: Commit** `payment: let the scheduler claim and follow up without calling settlement`

---

### Task 5: Stateless settlement participant

**Files:**
- Modify: `settlement/application/port/out/SettlementProvider.java`, `settlement/adapter/out/http/HttpSettlementProvider.java`
- Modify: `settlement/application/service/SettlePaymentService.java`
- Create: `settlement/application/port/in/SettlementFollowUpUseCase.java`, `settlement/application/service/SettlementFollowUpService.java`
- Modify: `settlement/adapter/in/messaging/SettlementCommandListener.java`
- Delete: `settlement/domain/SettleResult.java`, `settlement/application/port/in/SettlementQueriesUseCase.java`, `SettlementQueryUnavailableException.java`, `settlement/application/service/SettlementQueriesService.java`
- Modify: `shared/messaging/SagaMessage.java` (delete `SettlementConfirmed` and `SettlementRejected` and their `@JsonSubTypes`), `SagaOrchestratorService.handle` (drop their cases)
- Modify: `src/test/java/com/boletopay/support/FaultInjectingSettlementProvider.java` (new `settle` signature)
- Test: `src/test/java/com/boletopay/settlement/application/service/SettlePaymentServiceTest.java`, `SettlementFollowUpServiceTest.java` (new)

**Interfaces:**
- Produces:
  - `SettlementProvider`: `void settle(String key, long amountCents)` returns normally on `202` and throws `SettlementUnavailableException` otherwise. `QueryResult query(String key)` and `CancelResult cancel(String key)` stay.
  - `SettlementFollowUpUseCase { void query(SagaMessage.QuerySettlement cmd); void cancel(SagaMessage.CancelSettlement cmd); }`
  - Every participant call goes through `CallProtection.protect`. The HTTP call happens outside any transaction, and only the outbox append is transactional, as `SettlePaymentService` does today.
  - Publishes: settle gives `SettlementAccepted` or `SettlementOutcomeUnknown`. Query gives `SettlementStatus(status)`, with `UNREACHABLE` on `SettlementUnavailableException`. Cancel gives `SettlementCancelResult(outcome)`, with `UNREACHABLE` on `SettlementUnavailableException`.

- [ ] **Step 1: Update `SettlePaymentServiceTest`**
  - `acceptedPublishesAccepted`
  - `timeoutsRetryThreeTimesThenReportUnknown` (3 provider calls, `SettlementOutcomeUnknown`)
  - `openCircuitReportsUnknownWithoutCalling`
  - `transientFailureThenAcceptPublishesAccepted`
  - Delete `rejectionIsNotRetried`.

- [ ] **Step 2: Write `SettlementFollowUpServiceTest`** with the same fakes as `SettlePaymentServiceTest`:
  - `queryPublishesStatus` (parameterized over the four `QueryResult` values)
  - `queryUnavailablePublishesUnreachable`
  - `cancelPublishesOutcome` (parameterized over the four `CancelResult` values)
  - `cancelUnavailablePublishesUnreachable`

- [ ] **Step 3: Run, expect FAIL**

Run: `./mvnw -q test -Dtest='SettlePaymentServiceTest,SettlementFollowUpServiceTest'`

- [ ] **Step 4: Implement.** `HttpSettlementProvider.settle` uses `.retrieve().toBodilessEntity()` and requires status `202`. Any other 2xx throws `SettlementUnavailableException`. The listener switches over the three commands.

- [ ] **Step 5: Run Step 3's command plus `-Dtest=ArchitectureTest,MessageCodecTest`, expect PASS**

- [ ] **Step 6: Commit** `settlement: accept asynchronously and answer queries and cancels by command`

---

### Task 6: Asynchronous mock settlement

**Files:**
- Modify: `src/main/java/com/boletopay/mockprovider/MockSettlementStore.java`, `MockSettlementController.java`, `MockSettlementProperties.java`
- Create: `src/main/resources/db/migration/V8__mock_settlement_async.sql`
- Modify: `src/test/resources/application-test.yml` (`mock-settlement: { hang: 800ms, resolve-after: 1s }`)
- Test: `src/test/java/com/boletopay/mockprovider/MockSettlementIT.java`

**Interfaces:**
- Produces:
  - `MockSettlementProperties(Duration hang, Duration resolveAfter)` with defaults `5s`, `2s`.
  - `MockSettlementStore.SettleOutcome(boolean accepted, boolean hang)`. `accepted == false` means answer `503`.
  - `POST /mock-settlement/settlements/{key}` answers `202` with no body, or `503`. `GET` and `POST .../cancel` keep their bodies.
  - Columns `mock_settlement.accepted_at timestamptz` and `mock_settlement.outcome text CHECK (outcome IN ('SETTLED','REJECTED'))`, both nullable. A row in `IN_FLIGHT` with a null `outcome` stays `IN_FLIGHT` forever. Tests use this to hold a key in flight.

- [ ] **Step 1: Rewrite `MockSettlementIT`** with the store's injected `Clock` (the test `MutableClock`). Keep the cancel tests. Replace the settle tests:
  - `defaultAcceptsThenResolvesSettled`: `POST` gives `202`. `GET` gives `IN_FLIGHT`. After `advance(1s)`, `GET` gives `SETTLED`.
  - `repeatPostOnKnownKeyIsAccepted`: a pending key, then a resolved key, then a cancelled key all give `202`. The stored row is unchanged.
  - `amount66ResolvesRejected`
  - `amount77AcceptsThenHangs`: the response takes at least `hang`, and the row exists in `IN_FLIGHT`.
  - `amount88RefusesUntilQueried`: `503`, no row. `GET` gives `NEVER_SEEN`. `POST` gives `202`.
  - `amount99RefusesTwiceThenAccepts`
  - `inFlightWithoutOutcomeNeverResolves`
  - `cancelResolvesDueRowFirst`: a due row answers `ALREADY_SETTLED`, not `IN_FLIGHT`.

- [ ] **Step 2: Run, expect FAIL**

Run: `./mvnw -q verify -Dit.test=MockSettlementIT -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`

- [ ] **Step 3: Implement.** Settle inserts `IN_FLIGHT` with `outcome` and `accepted_at = now` (`ON CONFLICT DO NOTHING`), and an existing row means accepted. Query and cancel first run `UPDATE mock_settlement SET status = outcome WHERE settlement_key = ? AND status = 'IN_FLIGHT' AND outcome IS NOT NULL AND accepted_at + resolveAfter <= now`, then read as today.

- [ ] **Step 4: Run Step 2's command, expect PASS**

- [ ] **Step 5: Commit** `mock: accept settlements asynchronously and resolve them after a delay`

---

### Task 7: End-to-end flows through Kafka

**Files:**
- Modify: `src/test/java/com/boletopay/support/IntegrationTest.java`
- Modify: `src/test/java/com/boletopay/payment/application/service/SagaEndToEndIT.java`, `ReconciliationIT.java`, `SagaFlowToSettlementIT.java`
- Modify: `src/test/java/com/boletopay/balance/adapter/in/messaging/BalanceCommandListenerIT.java`
- Modify: `src/test/java/com/boletopay/payment/adapter/in/web/PaymentApiIT.java` (only if it asserts settlement states)

**Interfaces:**
- Produces: `protected void driveUntil(UUID sagaId, SagaState state)` in `IntegrationTest`. It loops with a 30s Awaitility cap: `clock.advance(Duration.ofSeconds(2))`, `ReconcileSettlementsUseCase.runOnce()`, check the state. Background schedulers stay disabled in the test profile.

- [ ] **Step 1: Rewrite the scenarios**
  - `SagaEndToEndIT`:
    - happy: `DONE`, reservation `CAPTURED`. History contains `RESERVED_BALANCE → SETTLEMENT_SENT` with trigger `SETTLEMENT_ACCEPTED`.
    - `.66`: `REJECTED`, reason `SETTLEMENT_REJECTED`, reservation `RELEASED`.
    - `.77`: the history has `SETTLEMENT_OUTCOME_UNKNOWN`, then `DONE`. The reservation is never `RELEASED`.
    - `.99`: `DONE`.
  - `ReconciliationIT`: keep each existing scenario's intent and replace synchronous `runOnce` expectations with `driveUntil` or awaits.
    - `unansweredSettlementIsReconciledAfterStaleAfter` becomes `missingAcceptanceTimesOutToUnknown` (poller paused so `SettlePayment` is never published, `advance(30s)`, `runOnce`, `SETTLEMENT_UNKNOWN` with `SETTLEMENT_TIMED_OUT`).
    - Add `lateAcceptanceInUnknownMovesToSent`: park a happy-amount saga with `faults.unreachable`, insert a mock row `IN_FLIGHT` with null outcome for its key, clear `unreachable`, `runOnce`, await `SETTLEMENT_SENT` with `lastTrigger == SETTLEMENT_ACCEPTED`.
    - Delete `concurrentRunsClaimDisjointSagas` only if `SchedulerClaimIT` already proves the same thing. Otherwise adapt it.
  - `SagaFlowToSettlementIT`: `validPaymentSendsSettlementWithKeyAndCommand` asserts `RESERVED_BALANCE` (not `SETTLEMENT_SENT`) right after `BalanceReserved` with the poller paused. `lateEventOnTerminalSagaIsNoOp` uses `SettlementStatus(SETTLED)`.
  - `BalanceCommandListenerIT`: replace `RESERVED_BALANCE`/`SETTLEMENT_SENT` assertions to match.

- [ ] **Step 2: Run the full suite, expect PASS**

Run: `./mvnw verify`
Expected: `BUILD SUCCESS`, 0 failures

- [ ] **Step 3: Commit** `test: drive settlement flows through the polling scheduler`

---

### Task 8: Demo and documentation

**Files:**
- Modify: `smoke.sh`, `README.md`
- Test: `src/test/java/com/boletopay/ReadmeTest.java` (update the mermaid count only if the number of diagrams changes)

- [ ] **Step 1: Update `smoke.sh`**
  - Step 3 (`.66`) still polls to `REJECTED`.
  - Step 4 (`.77`) still requires `SETTLEMENT_OUTCOME_UNKNOWN` in the history, then `DONE`.
  - Step 5 (`.88`) still requires `resendCount >= 1`.
  - Update the timing text in the step titles and in README section 2 to what the stack actually shows. Run it against `docker compose up --build` and record the observed seconds.

- [ ] **Step 2: Update the README**
  - section 1 (the summary sentence about `SETTLEMENT_UNKNOWN` stays true)
  - section 3 demo behaviours
  - section 5: state table, transition diagram, the "one transaction" subsection (now `VALIDATED → RESERVED_BALANCE` + key + `SettlePayment`), "When reconciliation acts" (the scheduler and the `next_attempt_at` table from the spec), reconciliation steps, timeouts table and the property list (`saga.accept-timeout`, `saga.poll-interval`, `reconciliation.interval` 1s)
  - every sequence diagram (acceptance, then polling)
  - section 7 mock contract (`202`, `resolve-after`, idempotent repeat `POST`)
  - no em-dashes

- [ ] **Step 3: Run**

Run: `./mvnw -q test -Dtest=ReadmeTest && ./smoke.sh`
Expected: PASS and `SMOKE OK`

- [ ] **Step 4: Commit** `docs: describe asynchronous settlement and polling`
