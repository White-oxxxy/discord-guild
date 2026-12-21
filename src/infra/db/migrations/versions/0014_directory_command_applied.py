"""Separate observation identity from directory progress"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0014"
down_revision: str | Sequence[str] | None = "0013"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "directory_observations",
        sa.Column(
            "command_applied", sa.Boolean(), nullable=False, server_default=sa.true()
        ),
    )


def downgrade() -> None:
    if op.get_bind().scalar(
        sa.text(
            "SELECT 1 FROM directory_observations WHERE NOT command_applied LIMIT 1"
        )
    ):
        message = "Cannot downgrade while directory commands are unapplied"
        raise CommandError(message)

    op.drop_column("directory_observations", "command_applied")
