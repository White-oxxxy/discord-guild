"""applied collector directory positions"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0005"
down_revision: str | Sequence[str] | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "directory_observations",
        sa.Column("guild_id", sa.String(), nullable=False),
        sa.Column("stream_position", sa.Numeric(20, 0), nullable=False),
        sa.Column("observation_id", sa.Uuid(), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(), nullable=False),
        sa.Column("entity_id", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("guild_id", "stream_position"),
        sa.UniqueConstraint("guild_id", "observation_id"),
        sa.CheckConstraint("stream_position BETWEEN 1 AND 18446744073709551615"),
    )
    op.create_index(
        "ix_directory_observations_entity",
        "directory_observations",
        ["guild_id", "event_type", "entity_id", "stream_position"],
    )
    op.create_table(
        "directory_progress",
        sa.Column("guild_id", sa.String(), primary_key=True),
        sa.Column("applied_position", sa.Numeric(20, 0), nullable=False),
        sa.CheckConstraint("applied_position BETWEEN 0 AND 18446744073709551615"),
    )

    op.execute(
        """
        INSERT INTO directory_observations
            (guild_id, stream_position, observation_id, event_id, event_type, entity_id)
        SELECT payload->>'guild_id',
               (payload->>'stream_position')::DECIMAL(20, 0),
               (payload->>'observation_id')::UUID,
               event_id,
               event_type,
               CASE event_type
                   WHEN 'guild.member.observed' THEN payload->>'user_id'
                   WHEN 'guild.role.observed' THEN payload->>'role_id'
               END
        FROM (
            SELECT event_id, event_type, payload,
                   row_number() OVER (
                       PARTITION BY event_type, payload::STRING
                       ORDER BY processed_at, id
                   ) AS delivery
            FROM inbox
            WHERE subscription = 'command'
              AND status = 'PROCESSED'
              AND source_context = 'Collector'
              AND event_type IN (
                  'guild.member.observed',
                  'guild.role.observed',
                  'guild.member_audit.observed',
                  'guild.directory_sync.observed'
              )
        ) AS observations
        WHERE delivery = 1
        """
    )
    op.execute(
        """
        INSERT INTO directory_progress (guild_id, applied_position)
        SELECT guild_id, COALESCE(max(stream_position) FILTER (WHERE stream_position = ordinal), 0)
        FROM (
            SELECT guild_id, stream_position,
                   row_number() OVER (PARTITION BY guild_id ORDER BY stream_position) AS ordinal
            FROM directory_observations
        ) AS positions
        GROUP BY guild_id
        """
    )


def downgrade() -> None:
    op.drop_table("directory_progress")
    op.drop_table("directory_observations")
