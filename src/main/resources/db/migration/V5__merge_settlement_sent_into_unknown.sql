-- SETTLEMENT_SENT is merged into SETTLEMENT_UNKNOWN: once SettlePayment is sent the outcome is unknown until an
-- answer arrives, and next_attempt_at alone says when reconciliation should ask. A saga that was in SETTLEMENT_SENT
-- becomes due when the old sweep would have picked it up (updated_at + the default 30s reconciliation.stale-after).
UPDATE saga
SET state = 'SETTLEMENT_UNKNOWN',
    next_attempt_at = GREATEST(updated_at + interval '30 seconds', next_attempt_at)
WHERE state = 'SETTLEMENT_SENT';

-- The history is read back into the SagaState enum, which no longer has SETTLEMENT_SENT.
UPDATE saga_transition SET from_state = 'SETTLEMENT_UNKNOWN' WHERE from_state = 'SETTLEMENT_SENT';
UPDATE saga_transition SET to_state = 'SETTLEMENT_UNKNOWN' WHERE to_state = 'SETTLEMENT_SENT';

DROP INDEX saga_reconcilable;
CREATE INDEX saga_reconcilable ON saga (next_attempt_at) WHERE state = 'SETTLEMENT_UNKNOWN';
