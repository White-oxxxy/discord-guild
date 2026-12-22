"""Index active Inbox deliveries by partition and order"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0021"
down_revision: str | Sequence[str] | None = "0020"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "ix_inbox_partition_head",
        "inbox_deliveries",
        [
            "subscription",
            "source_context",
            "aggregate_type",
            "queue_key",
            "event_created_at",
            "id",
        ],
        postgresql_where=sa.text("status IN ('PENDING', 'PROCESSING')"),
    )


def downgrade() -> None:
    op.drop_index("ix_inbox_partition_head", table_name="inbox_deliveries")
