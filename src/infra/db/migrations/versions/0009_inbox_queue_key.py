"""Partition pending directory commands by guild"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0009"
down_revision: str | Sequence[str] | None = "0008"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _index(name: str, key: str) -> None:
    op.create_index(
        name,
        "inbox",
        [
            "subscription",
            "event_created_at",
            "id",
            "source_context",
            "aggregate_type",
            key,
        ],
        postgresql_where=sa.text("status IN ('PENDING', 'PROCESSING')"),
    )


def upgrade() -> None:
    op.add_column(
        "inbox",
        sa.Column(
            "queue_key",
            sa.String(),
            sa.Computed(
                "CASE WHEN subscription = 'command' AND aggregate_type = 'DiscordObservation' "
                "THEN coalesce(payload->>'guild_id', aggregate_id) ELSE aggregate_id END",
                persisted=True,
            ),
            nullable=False,
        ),
    )
    _index("ix_inbox_partition_queue", "queue_key")
    op.drop_index("ix_inbox_subscription_queue", table_name="inbox")


def downgrade() -> None:
    _index("ix_inbox_subscription_queue", "aggregate_id")
    op.drop_index("ix_inbox_partition_queue", table_name="inbox")
    op.drop_column("inbox", "queue_key")
