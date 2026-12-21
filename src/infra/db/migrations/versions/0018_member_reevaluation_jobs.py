"""Member reevaluation jobs"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0018"
down_revision: str | Sequence[str] | None = "0017"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "member_reevaluation_jobs",
        sa.Column("opening_event_id", sa.Uuid(), nullable=False),
        sa.Column("trigger_event_id", sa.Uuid(), nullable=False),
        sa.Column(
            "status",
            sa.Enum(
                "pending",
                "completed",
                "manual",
                "failed",
                native_enum=False,
                create_constraint=True,
                name="ck_member_reevaluation_job_status",
            ),
            server_default="pending",
            nullable=False,
        ),
        sa.Column("attempts", sa.BigInteger(), server_default="0", nullable=False),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("last_error_code", sa.String(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint("attempts >= 0"),
        sa.ForeignKeyConstraint(["opening_event_id"], ["domain_events.event_id"]),
        sa.ForeignKeyConstraint(["trigger_event_id"], ["domain_events.event_id"]),
        sa.PrimaryKeyConstraint("opening_event_id", "trigger_event_id"),
    )
    op.create_index(
        "ix_member_reevaluation_jobs_ready",
        "member_reevaluation_jobs",
        ["status", "next_attempt_at"],
    )
    op.execute("""
        INSERT INTO member_reevaluation_jobs (opening_event_id, trigger_event_id)
        SELECT opening_event_id, opening_event_id FROM member_open_reconciliations
    """)


def downgrade() -> None:
    op.drop_table("member_reevaluation_jobs")
