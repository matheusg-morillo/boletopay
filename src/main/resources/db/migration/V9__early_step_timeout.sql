-- RECEIVED and VALIDATED get a step timeout: the scheduler resends the step's command when the reply is lost.
DROP INDEX saga_reconcilable;
CREATE INDEX saga_reconcilable ON saga (next_attempt_at)
  WHERE state IN ('RECEIVED', 'VALIDATED', 'RESERVED_BALANCE', 'SETTLEMENT_SENT', 'SETTLEMENT_UNKNOWN');
-- Sagas already waiting in these states had no schedule: make them due now.
UPDATE saga SET next_attempt_at = now() WHERE state IN ('RECEIVED', 'VALIDATED') AND next_attempt_at IS NULL;
