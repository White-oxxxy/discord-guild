"""Open member reconciliation index"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0017"
down_revision: str | Sequence[str] | None = "0016"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "member_open_reconciliations",
        sa.Column("guild_id", sa.String(), nullable=False),
        sa.Column("decision_id", sa.Uuid(), nullable=False),
        sa.Column("user_id", sa.String(), nullable=False),
        sa.Column("membership_id", sa.Uuid(), nullable=False),
        sa.Column("opening_event_id", sa.Uuid(), nullable=False),
        sa.ForeignKeyConstraint(["opening_event_id"], ["domain_events.event_id"]),
        sa.PrimaryKeyConstraint("guild_id", "decision_id"),
    )
    op.create_index(
        "ix_member_open_reconciliations_member",
        "member_open_reconciliations",
        ["guild_id", "user_id", "membership_id"],
    )
    op.execute("""
        INSERT INTO member_open_reconciliations
            (guild_id, decision_id, user_id, membership_id, opening_event_id)
        SELECT opened.payload->'key'->>'guild_id',
               CAST(opened.payload->>'decision_id' AS UUID),
               opened.payload->'key'->>'user_id',
               CAST(opened.payload->'proposal'->>'fact_id' AS UUID),
               opened.event_id
        FROM domain_events AS opened
        WHERE opened.event_type = 'guild.member_reconciliation.reassessment_opened'
          AND opened.payload->'proposal'->>'action' = 'correct'
          AND NOT EXISTS (
              SELECT 1 FROM domain_events AS finished
              WHERE finished.aggregate_id = opened.aggregate_id
                AND finished.event_type IN (
                    'guild.member_reconciliation.accepted',
                    'guild.member_reconciliation.rejected',
                    'guild.member_reconciliation.unchanged'
                )
          )
    """)


def downgrade() -> None:
    op.drop_table("member_open_reconciliations")
