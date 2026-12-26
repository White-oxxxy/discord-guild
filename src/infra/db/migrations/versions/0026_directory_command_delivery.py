"""Keep the original command delivery for applied directory observations"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0026"
down_revision: str | Sequence[str] | None = "0025"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "directory_observations",
        sa.Column("command_delivery_id", sa.Uuid(), nullable=True),
    )
    op.create_check_constraint(
        "ck_directory_command_delivery",
        "directory_observations",
        "command_delivery_id IS NULL OR command_applied",
    )


def downgrade() -> None:
    bound = sa.text(
        "SELECT 1 FROM directory_observations WHERE command_delivery_id IS NOT NULL LIMIT 1"
    )

    if op.get_bind().scalar(bound):
        message = (
            "Cannot downgrade while directory observations reference command deliveries"
        )
        raise CommandError(message)

    op.drop_constraint(
        "ck_directory_command_delivery", "directory_observations", type_="check"
    )
    op.drop_column("directory_observations", "command_delivery_id")
