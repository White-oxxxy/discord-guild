"""member audit evidence"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0004"
down_revision: str | Sequence[str] | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "member_audit_evidence",
        sa.Column("aggregate_id", sa.Uuid(), nullable=False),
        sa.Column("guild_id", sa.String(), nullable=False),
        sa.Column("user_id", sa.String(), nullable=False),
        sa.Column("membership_id", sa.Uuid(), nullable=True),
        sa.Column("fact_ids", JSONB(), nullable=False),
        sa.ForeignKeyConstraint(["aggregate_id"], ["aggregate_streams.aggregate_id"]),
        sa.PrimaryKeyConstraint("aggregate_id"),
    )
    op.create_index(
        "ix_member_audit_evidence_member",
        "member_audit_evidence",
        ["guild_id", "user_id"],
    )
    op.execute(
        """
        INSERT INTO member_audit_evidence (aggregate_id, guild_id, user_id, fact_ids)
        SELECT aggregate_id,
               payload->'observation'->'key'->>'guild_id',
               payload->'observation'->'key'->>'user_id',
               '[]'::JSONB
        FROM domain_events
        WHERE event_type = 'guild.member.audit_observed'
        """
    )


def downgrade() -> None:
    op.drop_table("member_audit_evidence")
