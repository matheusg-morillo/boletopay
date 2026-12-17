CREATE TABLE account (id text PRIMARY KEY, balance_cents bigint NOT NULL CHECK (balance_cents >= 0));
-- A declined ReserveBalance is recorded, so a redelivered duplicate repeats the decline instead of
-- debiting a balance that rose in the meantime.
CREATE TABLE reservation (
  id uuid PRIMARY KEY, saga_id uuid NOT NULL UNIQUE, account_id text NOT NULL REFERENCES account(id),
  amount_cents bigint NOT NULL, status text NOT NULL CHECK (status IN ('HELD','CAPTURED','RELEASED','DECLINED')),
  created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL
);
INSERT INTO account VALUES ('ACC-001', 100000000), ('ACC-002', 10000);  -- R$ 1,000,000.00 and R$ 100.00
