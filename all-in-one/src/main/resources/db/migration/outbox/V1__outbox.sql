CREATE TABLE outbox (
  id              bigserial PRIMARY KEY,
  saga_id         uuid        NOT NULL,
  topic           text        NOT NULL,
  message_type    text        NOT NULL,
  payload         jsonb       NOT NULL,
  status          text        NOT NULL CHECK (status IN ('PENDING','PUBLISHED','FAILED')),
  attempts        int         NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL,
  created_at      timestamptz NOT NULL,
  published_at    timestamptz
);
CREATE INDEX outbox_unsent ON outbox (saga_id, id) WHERE status <> 'PUBLISHED';
