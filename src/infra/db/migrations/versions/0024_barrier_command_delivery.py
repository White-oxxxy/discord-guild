"""Bind a guild barrier to the command delivery verified at admission"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0024"
down_revision: str | Sequence[str] | None = "0023"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "inbox_processing_barriers",
        sa.Column("command_delivery_id", sa.Uuid(), nullable=True),
    )
    op.create_check_constraint(
        "ck_inbox_barrier_delivery",
        "inbox_processing_barriers",
        "command_delivery_id IS NULL OR (scope = 'guild' AND first_blocked_position IS NOT NULL)",
    )


def downgrade() -> None:
    bound = sa.text(
        "SELECT 1 FROM inbox_processing_barriers WHERE command_delivery_id IS NOT NULL LIMIT 1"
    )

    if op.get_bind().scalar(bound):
        message = "Cannot downgrade while Inbox barriers reference command deliveries"
        raise CommandError(message)

    op.drop_constraint(
        "ck_inbox_barrier_delivery", "inbox_processing_barriers", type_="check"
    )
    op.drop_column("inbox_processing_barriers", "command_delivery_id")
