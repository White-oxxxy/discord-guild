"""Index delayed Inbox deliveries"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0020"
down_revision: str | Sequence[str] | None = "0019"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "ix_inbox_deferred",
        "inbox_deliveries",
        [
            "subscription",
            "next_attempt_at",
            "source_context",
            "aggregate_type",
            "queue_key",
            "event_created_at",
            "id",
        ],
        postgresql_where=sa.text("next_attempt_at IS NOT NULL AND status = 'PENDING'"),
    )


def downgrade() -> None:
    op.drop_index("ix_inbox_deferred", table_name="inbox_deliveries")
