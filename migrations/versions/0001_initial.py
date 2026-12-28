"""Initial schema: contracts section 2, as written there.

Revision ID: 0001
Revises:
"""

from alembic import op

revision: str = "0001"
down_revision: str | None = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
CREATE TABLE applications (
  id                  uuid PRIMARY KEY,
  name                text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 100),
  endpoint_limit      integer NOT NULL DEFAULT 10,
  daily_message_limit integer NOT NULL DEFAULT 10000,
  created_at          timestamptz NOT NULL DEFAULT now()
)
        """
    )
    op.execute(
        """
CREATE TABLE api_keys (
  id             uuid PRIMARY KEY,
  application_id uuid NOT NULL REFERENCES applications(id) ON DELETE CASCADE,
  key_hash       text NOT NULL UNIQUE,
  prefix         text NOT NULL,
  created_at     timestamptz NOT NULL DEFAULT now(),
  revoked_at     timestamptz
)
        """
    )
    op.execute(
        """
CREATE TABLE endpoints (
  id             uuid PRIMARY KEY,
  application_id uuid NOT NULL REFERENCES applications(id) ON DELETE CASCADE,
  url            text NOT NULL,
  description    text NOT NULL DEFAULT '',
  secret         text NOT NULL,
  event_types    text[] NOT NULL DEFAULT '{}',
  disabled       boolean NOT NULL DEFAULT false,
  created_at     timestamptz NOT NULL DEFAULT now(),
  deleted_at     timestamptz
)
        """
    )
    op.execute(
        """
CREATE INDEX endpoints_app ON endpoints (application_id) WHERE deleted_at IS NULL
        """
    )
    op.execute(
        """
CREATE TABLE messages (
  id              uuid PRIMARY KEY,
  application_id  uuid NOT NULL REFERENCES applications(id) ON DELETE CASCADE,
  event_type      text NOT NULL,
  payload         jsonb NOT NULL,
  idempotency_key text,
  created_at      timestamptz NOT NULL DEFAULT now()
)
        """
    )
    op.execute(
        """
CREATE UNIQUE INDEX messages_idempotency
  ON messages (application_id, idempotency_key) WHERE idempotency_key IS NOT NULL
        """
    )
    op.execute(
        """
CREATE INDEX messages_app_created ON messages (application_id, created_at DESC, id DESC)
        """
    )
    op.execute(
        """
CREATE TABLE deliveries (
  id              uuid PRIMARY KEY,
  message_id      uuid NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
  endpoint_id     uuid NOT NULL REFERENCES endpoints(id),
  application_id  uuid NOT NULL REFERENCES applications(id) ON DELETE CASCADE,
  status          text NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'succeeded', 'failed')),
  attempt_count   integer NOT NULL DEFAULT 0,
  next_attempt_at timestamptz,
  replay_of       uuid REFERENCES deliveries(id),
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now()
)
        """
    )
    op.execute(
        """
CREATE INDEX deliveries_app_created ON deliveries (application_id, created_at DESC, id DESC)
        """
    )
    op.execute(
        """
CREATE INDEX deliveries_message ON deliveries (message_id)
        """
    )
    op.execute(
        """
CREATE INDEX deliveries_due ON deliveries (next_attempt_at)
  WHERE status = 'pending' AND next_attempt_at IS NOT NULL
        """
    )
    op.execute(
        """
CREATE TABLE attempts (
  id            uuid PRIMARY KEY,
  delivery_id   uuid NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
  attempt_no    integer NOT NULL CHECK (attempt_no >= 1),
  status_code   integer,
  latency_ms    integer NOT NULL,
  error         text,
  response_body text,
  created_at    timestamptz NOT NULL DEFAULT now(),
  UNIQUE (delivery_id, attempt_no)
)
        """
    )


def downgrade() -> None:
    for table in ("attempts", "deliveries", "messages", "endpoints", "api_keys", "applications"):
        op.drop_table(table)
