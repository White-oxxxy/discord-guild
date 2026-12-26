"""Coordinate quarantine registration and delivery by guild"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0023"
down_revision: str | Sequence[str] | None = "0022"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "directory_progress",
        sa.Column(
            "barrier_revision", sa.BigInteger(), nullable=False, server_default="0"
        ),
    )


def downgrade() -> None:
    if op.get_bind().scalar(sa.text("SELECT 1 FROM inbox_processing_barriers LIMIT 1")):
        message = "Cannot downgrade while Inbox barriers are active"
        raise CommandError(message)

    op.drop_column("directory_progress", "barrier_revision")
