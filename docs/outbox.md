# Transactional outbox

[Back to the README](../README.md)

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

## Failure and retry

| Failure | What happens | Who retries |
|---|---|---|
| The transaction itself fails (Postgres down, constraint violation) | Nothing commits: no state change, no outbox row | The caller. The API client retries with the same `Idempotency-Key`. A consumer leaves its offset uncommitted and Kafka redelivers. |
| Row committed, publish fails (broker down, timeout) | Row stays `PENDING`, however long the outage lasts | The dispatcher, on a later poll, with backoff capped at 60s |
| Publish succeeded, crash before marking the row published | Row is published again | Nobody needs to. Consumers dedupe ([idempotency layer 2](saga.md#idempotency)) |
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

## Dispatcher read cycle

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

## Alternatives considered for reading the outbox

| Option | Why not chosen |
|---|---|
| **Publish right after commit, sweeper for leftovers.** The writer sends in `afterCommit` and deletes the row on ack. The poller only picks up rows the immediate send missed. | Lower latency, but two publishers can race. Per-saga ordering then rests on the "one unsent row per saga" invariant holding forever, and the sweeper needs a grace period to avoid re-sending rows whose immediate send is still in progress. More moving parts for a 200ms gain. |
| **CDC with Debezium.** Kafka Connect reads the Postgres WAL and routes outbox rows with the Outbox Event Router. | The production-grade answer: WAL commit order, one publisher, no polling. Rejected for this exercise because it adds a Kafka Connect JVM and a connector-registration step to the cold start (a hard acceptance criterion), and it moves the retry story from readable code into connector configuration. See [Not built](architecture.md#not-built). |
| **`LISTEN/NOTIFY`** to wake the poller. | Saves at most 200ms per hop and adds a dedicated listening connection. Not worth it for the demo. |

Defaults in the code: poll every 200ms, 5s send timeout, 100 rows per cycle, 10 attempts before a row with a non-retriable error becomes `FAILED`, advisory lock key `4242`.

## Sequence diagram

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
