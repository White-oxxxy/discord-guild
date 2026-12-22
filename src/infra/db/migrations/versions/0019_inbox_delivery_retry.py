"""Delay technical retries per Inbox delivery"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0019"
down_revision: str | Sequence[str] | None = "0018"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "inbox_deliveries",
        sa.Column("failure_count", sa.BigInteger(), nullable=False, server_default="0"),
    )
    op.add_column(
        "inbox_deliveries",
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "inbox_deliveries",
        sa.Column("last_error_code", sa.String(), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("inbox_deliveries", "last_error_code")
    op.drop_column("inbox_deliveries", "next_attempt_at")
    op.drop_column("inbox_deliveries", "failure_count")
