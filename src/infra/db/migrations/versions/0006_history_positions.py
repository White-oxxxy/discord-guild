"""guild history positions"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0006"
down_revision: str | Sequence[str] | None = "0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "history_positions",
        sa.Column("guild_id", sa.String(), primary_key=True),
        sa.Column("last_position", sa.Numeric(20, 0), nullable=False),
        sa.CheckConstraint("last_position BETWEEN 1 AND 18446744073709551615"),
    )


def downgrade() -> None:
    op.drop_table("history_positions")
