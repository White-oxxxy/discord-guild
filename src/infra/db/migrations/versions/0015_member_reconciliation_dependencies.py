"""Member reconciliation dependencies"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0015"
down_revision: str | Sequence[str] | None = "0014"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "member_reconciliation_dependencies",
        sa.Column("result_event_id", sa.Uuid(), nullable=False),
        sa.Column("guild_id", sa.String(), nullable=False),
        sa.Column("user_id", sa.String(), nullable=False),
        sa.Column("membership_id", sa.Uuid(), nullable=False),
        sa.Column("decision_id", sa.Uuid(), nullable=False),
        sa.Column("time_event_id", sa.Uuid(), nullable=False),
        sa.ForeignKeyConstraint(["result_event_id"], ["domain_events.event_id"]),
        sa.ForeignKeyConstraint(["time_event_id"], ["domain_events.event_id"]),
        sa.PrimaryKeyConstraint("result_event_id"),
    )
    op.create_index(
        "ix_member_reconciliation_dependencies_member",
        "member_reconciliation_dependencies",
        ["guild_id", "user_id", "membership_id"],
    )
    op.execute(
        """
        INSERT INTO member_reconciliation_dependencies
            (result_event_id, guild_id, user_id, membership_id, decision_id, time_event_id)
        SELECT accepted.event_id,
               accepted.payload->'key'->>'guild_id',
               accepted.payload->'key'->>'user_id',
               fact.event_id,
               CAST(accepted.payload->>'decision_id' AS UUID),
               correction.event_id
        FROM domain_events AS accepted
        JOIN domain_events AS review
          ON review.aggregate_id = accepted.aggregate_id AND review.aggregate_version = 1
        JOIN domain_events AS fact
          ON fact.event_id = CAST(review.payload->'proposal'->>'fact_id' AS UUID)
        JOIN domain_events AS correction
          ON correction.aggregate_id = fact.aggregate_id
         AND correction.aggregate_version = COALESCE(
             CAST(accepted.payload->>'member_version' AS INT8),
             CAST(review.payload->'proposal'->>'expected_version' AS INT8)
         ) + 1
        WHERE accepted.event_type = 'guild.member_reconciliation.accepted'
          AND review.event_type IN ('guild.member_reconciliation.opened', 'guild.member_reconciliation.reassessment_opened')
          AND review.payload->'proposal'->>'action' = 'correct'
          AND fact.event_type IN ('guild.member.joined', 'guild.member.discovered')
          AND correction.event_type = 'guild.member.membership_corrected'
          AND correction.payload->>'fact_id' = CAST(fact.event_id AS STRING)
          AND correction.payload->'observation'->>'observation_id' = CAST(accepted.event_id AS STRING)
          AND correction.payload->'observation'->'key' = accepted.payload->'key'
        """
    )


def downgrade() -> None:
    op.drop_table("member_reconciliation_dependencies")
