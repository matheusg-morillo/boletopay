CREATE TABLE saga (
  id uuid PRIMARY KEY, state text NOT NULL, reason text, last_trigger text,
  barcode text NOT NULL, amount_cents bigint NOT NULL, payer_account_id text NOT NULL,
  settlement_key text UNIQUE, attempts int NOT NULL DEFAULT 0, resend_count int NOT NULL DEFAULT 0,
  next_attempt_at timestamptz, deadline_at timestamptz NOT NULL,
  created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL
);
-- next_attempt_at is the whole schedule: set while the saga waits on a participant, including a terminal
-- saga whose capture or release balance has not confirmed, and null once there is nothing left to do.
CREATE INDEX saga_reconcilable ON saga (next_attempt_at) WHERE next_attempt_at IS NOT NULL;
CREATE TABLE saga_transition (
  id bigserial PRIMARY KEY, saga_id uuid NOT NULL REFERENCES saga(id),
  from_state text, to_state text NOT NULL, trigger text NOT NULL, at timestamptz NOT NULL
);
CREATE TABLE idempotency_key (
  key text PRIMARY KEY, request_hash text NOT NULL, saga_id uuid NOT NULL, created_at timestamptz NOT NULL
);
