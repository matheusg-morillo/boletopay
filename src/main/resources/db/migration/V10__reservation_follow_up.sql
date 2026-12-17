-- next_attempt_at is now the whole schedule: set while the saga waits on a participant, including a terminal
-- saga whose capture or release balance has not confirmed, and null once there is nothing left to do.
DROP INDEX saga_reconcilable;
CREATE INDEX saga_reconcilable ON saga (next_attempt_at) WHERE next_attempt_at IS NOT NULL;
-- Terminal sagas kept a stale schedule from their previous state.
UPDATE saga SET next_attempt_at = NULL WHERE state IN ('DONE', 'REJECTED');
-- Those whose funds are still held lost their capture or release: resend now.
UPDATE saga s SET next_attempt_at = now()
FROM reservation r
WHERE r.saga_id = s.id AND r.status = 'HELD' AND s.state IN ('DONE', 'REJECTED');
