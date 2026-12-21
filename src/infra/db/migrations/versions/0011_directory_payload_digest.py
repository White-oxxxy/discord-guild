"""Preserve directory observation identity after inbox cleanup"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0011"
down_revision: str | Sequence[str] | None = "0010"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "directory_observations",
        sa.Column("payload_sha256", sa.String(), nullable=True),
    )
    op.create_unique_constraint(
        "uq_directory_observations_event_id",
        "directory_observations",
        ["event_id"],
    )


def downgrade() -> None:
    op.execute(
        "DROP INDEX directory_observations@uq_directory_observations_event_id CASCADE"
    )
    op.drop_column("directory_observations", "payload_sha256")
