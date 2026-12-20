"""member history revisions"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0007"
down_revision: str | Sequence[str] | None = "0006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "member_history",
        sa.Column("guild_id", sa.String(), nullable=False),
        sa.Column("fact_id", sa.Uuid(), nullable=False),
        sa.Column("revision", sa.BigInteger(), nullable=False),
        sa.Column("stream_position", sa.Numeric(20, 0), nullable=False),
        sa.Column("user_id", sa.String(), nullable=False),
        sa.Column("membership_id", sa.Uuid(), nullable=False),
        sa.Column("role_id", sa.String(), nullable=True),
        sa.Column("action", sa.String(), nullable=False),
        sa.Column("retracted", sa.Boolean(), nullable=False),
        sa.Column("correction_reason", sa.String(), nullable=True),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(), nullable=False),
        sa.Column("event_version", sa.BigInteger(), nullable=False),
        sa.Column("source_context", sa.String(), nullable=False),
        sa.Column("aggregate_id", sa.Uuid(), nullable=False),
        sa.Column("aggregate_type", sa.String(), nullable=False),
        sa.Column("aggregate_version", sa.BigInteger(), nullable=False),
        sa.Column("observation_id", sa.Uuid(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("delivery", sa.String(), nullable=False),
        sa.Column("supporting_observation_ids", sa.ARRAY(sa.Uuid()), nullable=False),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_confirmed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("first_conflicting_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("guild_id", "fact_id", "revision"),
        sa.UniqueConstraint("event_id"),
        sa.UniqueConstraint("guild_id", "stream_position"),
        sa.CheckConstraint("revision BETWEEN 1 AND 4294967295"),
        sa.CheckConstraint("event_version BETWEEN 1 AND 4294967295"),
        sa.CheckConstraint("aggregate_version > 0"),
        sa.CheckConstraint("stream_position BETWEEN 1 AND 18446744073709551615"),
        sa.CheckConstraint(
            "(event_type = 'guild.membership.recorded' AND role_id IS NULL "
            "AND action IN ('discovered', 'joined', 'left')) OR "
            "(event_type = 'guild.member_role.recorded' AND role_id IS NOT NULL "
            "AND action IN ('initial', 'assigned', 'removed', 'role_deleted', 'membership_ended'))"
        ),
    )


def downgrade() -> None:
    op.drop_table("member_history")
