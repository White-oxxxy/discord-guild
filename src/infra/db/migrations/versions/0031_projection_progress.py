"""Track projection progress, ready keys and a shared signal budget"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0031"
down_revision: str | Sequence[str] | None = "0030"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _projection_key(name: str) -> tuple[sa.Column | sa.CheckConstraint, ...]:
    return (
        sa.Column("projection_group", sa.String(), primary_key=True),
        sa.Column("generation", sa.BigInteger(), primary_key=True),
        sa.Column("sequence_name", sa.String(), primary_key=True),
        sa.Column("sequence_key", sa.String(), primary_key=True),
        sa.CheckConstraint(
            "trim(projection_group) <> '' AND generation > 0 "
            "AND trim(sequence_name) <> '' AND trim(sequence_key) <> ''",
            name=name,
        ),
    )


def upgrade() -> None:
    op.create_table(
        "projection_checkpoints",
        *_projection_key("ck_projection_checkpoint_key"),
        sa.Column("applied_position", sa.Numeric(20, 0), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "applied_position BETWEEN 0 AND 18446744073709551615",
            name="ck_projection_checkpoint_position",
        ),
    )

    op.create_table(
        "projection_targets",
        *_projection_key("ck_projection_target_key"),
        sa.Column("target_position", sa.Numeric(20, 0), nullable=False),
        sa.CheckConstraint(
            "target_position BETWEEN 1 AND 18446744073709551615",
            name="ck_projection_target_position",
        ),
    )

    op.create_table(
        "projection_signal_limits",
        sa.Column("projection_group", sa.String(), primary_key=True),
        sa.Column("next_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("turn", sa.BigInteger(), nullable=False),
        sa.CheckConstraint(
            "trim(projection_group) <> '' AND turn >= 0",
            name="ck_projection_signal_limit",
        ),
    )
    op.execute(
        "INSERT INTO projection_signal_limits (projection_group, next_at, turn) "
        "VALUES ('member-history', now(), 0)"
    )


def downgrade() -> None:
    if op.get_bind().scalar(
        sa.text(
            "SELECT EXISTS (SELECT 1 FROM projection_checkpoints) "
            "OR EXISTS (SELECT 1 FROM projection_targets)"
        )
    ):
        raise CommandError("Cannot drop nonempty projection checkpoints or targets")

    op.drop_table("projection_signal_limits")
    op.drop_table("projection_targets")
    op.drop_table("projection_checkpoints")
