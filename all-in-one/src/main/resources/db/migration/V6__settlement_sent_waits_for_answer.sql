-- SETTLEMENT_SENT is back as the state that waits for settlement's answer. Reconciliation times it out to
-- SETTLEMENT_UNKNOWN once next_attempt_at passes, so it is scanned by its own index. Sagas already in
-- SETTLEMENT_UNKNOWN stay there: reconciliation asks settlement about them, which is safe whatever their history.
CREATE INDEX saga_settlement_sent ON saga (next_attempt_at) WHERE state = 'SETTLEMENT_SENT';
