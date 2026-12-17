CREATE TABLE saga (
  id uuid PRIMARY KEY, state text NOT NULL, reason text, last_trigger text,
  barcode text NOT NULL, amount_cents bigint NOT NULL, payer_account_id text NOT NULL,
  settlement_key text UNIQUE, attempts int NOT NULL DEFAULT 0, resend_count int NOT NULL DEFAULT 0,
  next_attempt_at timestamptz, deadline_at timestamptz NOT NULL,
  created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL
);
CREATE INDEX saga_reconcilable ON saga (next_attempt_at) WHERE state IN ('SETTLEMENT_UNKNOWN','SETTLEMENT_SENT');
CREATE TABLE saga_transition (
  id bigserial PRIMARY KEY, saga_id uuid NOT NULL REFERENCES saga(id),
  from_state text, to_state text NOT NULL, trigger text NOT NULL, at timestamptz NOT NULL
);
CREATE TABLE idempotency_key (
  key text PRIMARY KEY, request_hash text NOT NULL, saga_id uuid NOT NULL, created_at timestamptz NOT NULL
);
CREATE TABLE account (id text PRIMARY KEY, balance_cents bigint NOT NULL CHECK (balance_cents >= 0));
CREATE TABLE reservation (
  id uuid PRIMARY KEY, saga_id uuid NOT NULL UNIQUE, account_id text NOT NULL REFERENCES account(id),
  amount_cents bigint NOT NULL, status text NOT NULL CHECK (status IN ('HELD','CAPTURED','RELEASED')),
  created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL
);
INSERT INTO account VALUES ('ACC-001', 100000000), ('ACC-002', 10000);  -- R$ 1,000,000.00 and R$ 100.00
