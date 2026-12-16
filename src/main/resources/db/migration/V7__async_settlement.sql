-- Settlement is asynchronous: RESERVED_BALANCE waits for acceptance, SETTLEMENT_SENT is polled, and
-- SETTLEMENT_UNKNOWN is reconciled. One partial index serves the scheduler's claim.
DROP INDEX saga_settlement_sent;
DROP INDEX saga_reconcilable;
CREATE INDEX saga_reconcilable ON saga (next_attempt_at)
  WHERE state IN ('RESERVED_BALANCE', 'SETTLEMENT_SENT', 'SETTLEMENT_UNKNOWN');
-- SETTLEMENT_SENT used to mean "command committed". Under the new meaning ("settlement has it") that is not
-- known for these rows, so a query decides.
UPDATE saga SET state = 'SETTLEMENT_UNKNOWN', next_attempt_at = now() WHERE state = 'SETTLEMENT_SENT';
