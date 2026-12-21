"""Separate shared inbox events from subscription deliveries"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0012"
down_revision: str | Sequence[str] | None = "0011"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _indexes(table: str) -> None:
    op.create_index(
        "ix_inbox_retry_key",
        table,
        ["subscription", "retry_key"],
        postgresql_where=sa.text("retry_key IS NOT NULL"),
    )
    op.create_index(
        "ix_inbox_partition_queue",
        table,
        [
            "subscription",
            "event_created_at",
            "id",
            "source_context",
            "aggregate_type",
            "queue_key",
        ],
        postgresql_where=sa.text("status IN ('PENDING', 'PROCESSING')"),
    )


def upgrade() -> None:
    conflict = op.get_bind().scalar(
        sa.text("""
        SELECT event_id FROM (
            SELECT DISTINCT event_id, event_type, event_version, aggregate_id,
                aggregate_type, aggregate_version, payload::STRING, source_context, event_created_at
            FROM inbox
        ) AS messages
        GROUP BY event_id HAVING count(*) > 1 LIMIT 1
    """)
    )

    if conflict is not None:
        message = f"Conflicting inbox subscriptions for event {conflict}"
        raise CommandError(message)

    op.execute("""
        CREATE TABLE inbox_messages (
            event_id UUID PRIMARY KEY,
            event_type STRING NOT NULL,
            event_version INT NOT NULL DEFAULT 1,
            aggregate_id STRING NOT NULL,
            aggregate_type STRING NOT NULL,
            aggregate_version INT,
            payload JSONB NOT NULL,
            source_context STRING NOT NULL,
            event_created_at TIMESTAMPTZ NOT NULL
        )
    """)
    op.execute("""
        CREATE TABLE inbox_deliveries (
            id UUID PRIMARY KEY,
            subscription STRING NOT NULL CONSTRAINT ck_inbox_subscription
                CHECK (subscription IN ('command', 'projection')),
            event_id UUID NOT NULL REFERENCES inbox_messages(event_id),
            source_context STRING NOT NULL,
            aggregate_type STRING NOT NULL,
            queue_key STRING NOT NULL,
            event_created_at TIMESTAMPTZ NOT NULL,
            status inbox_message_status NOT NULL,
            processed_at TIMESTAMPTZ,
            retry_key STRING,
            created_at TIMESTAMP NOT NULL DEFAULT now(),
            updated_at TIMESTAMP NOT NULL DEFAULT now(),
            CONSTRAINT uq_inbox_subscription_event UNIQUE (subscription, event_id)
        )
    """)
    _indexes("inbox_deliveries")
    op.execute("""
        INSERT INTO inbox_messages
        SELECT DISTINCT ON (event_id) event_id, event_type, event_version, aggregate_id,
            aggregate_type, aggregate_version, payload, source_context, event_created_at
        FROM inbox
    """)
    op.execute("""
        INSERT INTO inbox_deliveries
        SELECT id, subscription, event_id, source_context, aggregate_type, queue_key,
            event_created_at, status, processed_at, retry_key, created_at, updated_at
        FROM inbox
    """)
    op.drop_table("inbox")


def downgrade() -> None:
    op.execute("""
        CREATE TABLE inbox (
            id UUID PRIMARY KEY,
            subscription STRING NOT NULL CONSTRAINT ck_inbox_subscription
                CHECK (subscription IN ('command', 'projection')),
            event_id UUID NOT NULL,
            event_type STRING NOT NULL,
            event_version INT NOT NULL DEFAULT 1,
            aggregate_id STRING NOT NULL,
            aggregate_type STRING NOT NULL,
            aggregate_version INT,
            payload JSONB NOT NULL,
            source_context STRING NOT NULL,
            status inbox_message_status NOT NULL,
            event_created_at TIMESTAMPTZ NOT NULL,
            processed_at TIMESTAMPTZ,
            created_at TIMESTAMP NOT NULL DEFAULT now(),
            updated_at TIMESTAMP NOT NULL DEFAULT now(),
            queue_key STRING AS (
                CASE WHEN subscription = 'command' AND aggregate_type = 'DiscordObservation'
                THEN coalesce(payload->>'guild_id', aggregate_id) ELSE aggregate_id END
            ) STORED NOT NULL,
            retry_key STRING,
            CONSTRAINT uq_inbox_subscription_event UNIQUE (subscription, event_id)
        )
    """)
    _indexes("inbox")
    op.execute("""
        INSERT INTO inbox (id, subscription, event_id, event_type, event_version,
            aggregate_id, aggregate_type, aggregate_version, payload, source_context,
            status, event_created_at, processed_at, created_at, updated_at, retry_key)
        SELECT d.id, d.subscription, m.event_id, m.event_type, m.event_version,
            m.aggregate_id, m.aggregate_type, m.aggregate_version, m.payload, m.source_context,
            d.status, m.event_created_at, d.processed_at, d.created_at, d.updated_at, d.retry_key
        FROM inbox_deliveries d JOIN inbox_messages m USING (event_id)
    """)
    op.drop_table("inbox_deliveries")
    op.drop_table("inbox_messages")
