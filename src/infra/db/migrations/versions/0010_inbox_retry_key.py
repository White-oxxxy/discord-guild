"""Index rejected commands waiting for a predecessor"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0010"
down_revision: str | Sequence[str] | None = "0009"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("inbox", sa.Column("retry_key", sa.String(), nullable=True))
    op.create_index(
        "ix_inbox_retry_key",
        "inbox",
        ["subscription", "retry_key"],
        postgresql_where=sa.text("retry_key IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_inbox_retry_key", table_name="inbox")
    op.drop_column("inbox", "retry_key")
