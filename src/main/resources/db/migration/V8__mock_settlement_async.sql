ALTER TABLE mock_settlement
  ADD COLUMN accepted_at timestamptz,
  ADD COLUMN outcome text CHECK (outcome IN ('SETTLED','REJECTED'));
