CREATE TABLE mock_settlement (
  settlement_key text PRIMARY KEY,
  status text NOT NULL CHECK (status IN ('SETTLED','REJECTED','IN_FLIGHT','CANCELLED')),
  amount_cents bigint, updated_at timestamptz NOT NULL,
  accepted_at timestamptz,
  outcome text CHECK (outcome IN ('SETTLED','REJECTED'))
);
CREATE TABLE mock_settlement_probe (
  settlement_key text PRIMARY KEY, settle_calls int NOT NULL DEFAULT 0, queried boolean NOT NULL DEFAULT false
);
