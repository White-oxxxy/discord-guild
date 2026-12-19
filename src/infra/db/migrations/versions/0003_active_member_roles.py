"""active member roles"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0003"
down_revision: str | Sequence[str] | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "active_member_roles",
        sa.Column("guild_id", sa.String(), nullable=False),
        sa.Column("role_id", sa.String(), nullable=False),
        sa.Column("aggregate_id", sa.Uuid(), nullable=False),
        sa.ForeignKeyConstraint(["aggregate_id"], ["aggregate_streams.aggregate_id"]),
        sa.PrimaryKeyConstraint("guild_id", "role_id", "aggregate_id"),
    )

    op.execute(
        """
        INSERT INTO active_member_roles (guild_id, role_id, aggregate_id)
        SELECT guild_id, role_id, aggregate_id
        FROM (
            SELECT payload->'observation'->'key'->>'guild_id' AS guild_id,
                   payload->>'role_id' AS role_id,
                   aggregate_id,
                   event_type,
                   row_number() OVER (
                       PARTITION BY aggregate_id, payload->>'role_id'
                       ORDER BY aggregate_version DESC
                   ) AS ordinal
            FROM domain_events
            WHERE event_type IN (
                'guild.member.role_discovered',
                'guild.member.role_assigned',
                'guild.member.role_removed',
                'guild.member.role_deleted',
                'guild.member.role_ended_with_membership'
            )
        ) AS assignments
        WHERE ordinal = 1
          AND event_type IN ('guild.member.role_discovered', 'guild.member.role_assigned')
        """
    )


def downgrade() -> None:
    op.drop_table("active_member_roles")
