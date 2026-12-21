"""Member reassessment jobs"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0016"
down_revision: str | Sequence[str] | None = "0015"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "member_reassessment_jobs",
        sa.Column("result_event_id", sa.Uuid(), nullable=False),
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
                name="ck_member_reassessment_job_status",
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
        sa.ForeignKeyConstraint(["result_event_id"], ["domain_events.event_id"]),
        sa.ForeignKeyConstraint(["trigger_event_id"], ["domain_events.event_id"]),
        sa.PrimaryKeyConstraint("result_event_id", "trigger_event_id"),
    )
    op.create_index(
        "ix_member_reassessment_jobs_ready",
        "member_reassessment_jobs",
        ["status", "next_attempt_at"],
    )
    op.execute("""
        INSERT INTO member_reassessment_jobs (result_event_id, trigger_event_id)
        SELECT candidates.result_event_id, candidates.trigger_event_id
        FROM (
            SELECT d.result_event_id, cause.event_id AS trigger_event_id
            FROM member_reconciliation_dependencies AS d
            JOIN domain_events AS accepted ON accepted.event_id = d.result_event_id
            JOIN domain_events AS cause
              ON cause.payload->'key'->>'guild_id' = d.guild_id
             AND cause.payload->'key'->>'user_id' = d.user_id
            WHERE cause.event_type = 'guild.member_evidence.invalidated'
              AND cause.aggregate_version > CAST(accepted.payload->>'evidence_version' AS INT8)

            UNION ALL

            SELECT d.result_event_id, cause.event_id AS trigger_event_id
            FROM member_reconciliation_dependencies AS d
            JOIN domain_events AS correction ON correction.event_id = d.time_event_id
            JOIN domain_events AS cause ON cause.aggregate_id = correction.aggregate_id
            WHERE cause.event_type IN ('guild.member.role_retracted', 'guild.member.membership_retracted')
              AND cause.payload->>'membership_id' = CAST(d.membership_id AS STRING)
              AND cause.aggregate_version > correction.aggregate_version
        ) AS candidates
        WHERE NOT EXISTS (
            SELECT 1 FROM domain_events AS linked
            WHERE linked.event_type IN (
                'guild.member_reconciliation.reassessment_opened',
                'guild.member_reconciliation.reassessment_triggered'
            )
              AND linked.payload->'reference'->>'result_event_id' = CAST(candidates.result_event_id AS STRING)
              AND linked.payload->'reference'->>'trigger_event_id' = CAST(candidates.trigger_event_id AS STRING)
        )
    """)


def downgrade() -> None:
    op.drop_table("member_reassessment_jobs")
