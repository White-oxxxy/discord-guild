"""Add delivery positions and per-key counters to Outbox"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0030"
down_revision: str | Sequence[str] | None = "0029"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "outbox_counters",
        sa.Column("ordering_key", sa.String(), primary_key=True),
        sa.Column("last_position", sa.BigInteger(), nullable=False),
        sa.CheckConstraint(
            "trim(ordering_key) <> '' AND last_position > 0",
            name="ck_outbox_counter",
        ),
    )

    op.add_column("outbox", sa.Column("ordering_key", sa.String(), nullable=True))
    op.add_column(
        "outbox", sa.Column("ordering_position", sa.BigInteger(), nullable=True)
    )
    op.create_check_constraint(
        "ck_outbox_ordering",
        "outbox",
        "(ordering_key IS NULL AND ordering_position IS NULL) OR "
        "(ordering_key IS NOT NULL AND trim(ordering_key) <> '' "
        "AND ordering_position IS NOT NULL AND ordering_position > 0)",
    )

    op.create_unique_constraint(
        "uq_outbox_ordering", "outbox", ["ordering_key", "ordering_position"]
    )
    op.create_index(
        "ix_outbox_active_positions",
        "outbox",
        ["ordering_key", "ordering_position"],
        postgresql_include=["event_created_at"],
        postgresql_where=sa.text("status != 'PUBLISHED'"),
    )


def downgrade() -> None:
    if op.get_bind().scalar(
        sa.text(
            "SELECT EXISTS (SELECT 1 FROM outbox_counters) "
            "OR EXISTS (SELECT 1 FROM outbox WHERE ordering_key IS NOT NULL)"
        )
    ):
        raise CommandError("Cannot drop assigned Outbox positions or counters")

    op.drop_index("ix_outbox_active_positions", table_name="outbox")
    op.execute("DROP INDEX outbox@uq_outbox_ordering CASCADE")
    op.drop_constraint("ck_outbox_ordering", "outbox", type_="check")
    op.drop_column("outbox", "ordering_position")
    op.drop_column("outbox", "ordering_key")
    op.drop_table("outbox_counters")
