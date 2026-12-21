"""Allow independent member evidence deliveries"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0013"
down_revision: str | Sequence[str] | None = "0012"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "directory_observations",
        sa.Column("evidence_delivery_id", sa.Uuid(), nullable=True),
    )
    op.create_check_constraint(
        "ck_inbox_delivery_subscription",
        "inbox_deliveries",
        "subscription IN ('command', 'projection', 'evidence')",
    )
    op.drop_constraint("ck_inbox_subscription", "inbox_deliveries", type_="check")


def downgrade() -> None:
    if op.get_bind().scalar(
        sa.text(
            "SELECT 1 FROM inbox_deliveries WHERE subscription = 'evidence' LIMIT 1"
        )
    ):
        message = "Cannot downgrade while evidence deliveries exist"
        raise CommandError(message)

    op.create_check_constraint(
        "ck_inbox_subscription",
        "inbox_deliveries",
        "subscription IN ('command', 'projection')",
    )
    op.drop_constraint(
        "ck_inbox_delivery_subscription", "inbox_deliveries", type_="check"
    )
    op.drop_column("directory_observations", "evidence_delivery_id")
