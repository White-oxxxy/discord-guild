"""Distinguish unresolved Kafka deliveries from explicit partition restrictions"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0025"
down_revision: str | Sequence[str] | None = "0024"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "inbox_processing_barriers",
        sa.Column(
            "awaiting_route", sa.Boolean(), nullable=False, server_default=sa.false()
        ),
    )
    op.create_check_constraint(
        "ck_inbox_barrier_route",
        "inbox_processing_barriers",
        "NOT awaiting_route OR scope = 'partition'",
    )


def downgrade() -> None:
    unresolved = sa.text(
        "SELECT 1 FROM inbox_processing_barriers WHERE awaiting_route LIMIT 1"
    )

    if op.get_bind().scalar(unresolved):
        message = "Cannot downgrade while Kafka deliveries await routing"
        raise CommandError(message)

    op.drop_constraint(
        "ck_inbox_barrier_route", "inbox_processing_barriers", type_="check"
    )
    op.drop_column("inbox_processing_barriers", "awaiting_route")
