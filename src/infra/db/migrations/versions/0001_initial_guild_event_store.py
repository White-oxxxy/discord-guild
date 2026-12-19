"""initial guild event store"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "aggregate_streams",
        sa.Column("aggregate_id", sa.Uuid(), nullable=False),
        sa.Column("aggregate_type", sa.String(), nullable=False),
        sa.Column("stream_key", sa.String(), nullable=False),
        sa.Column("current_version", sa.BigInteger(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("current_version >= 0"),
        sa.PrimaryKeyConstraint("aggregate_id"),
        sa.UniqueConstraint("aggregate_type", "stream_key"),
    )

    op.create_table(
        "domain_events",
        sa.Column("aggregate_id", sa.Uuid(), nullable=False),
        sa.Column("aggregate_version", sa.BigInteger(), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(), nullable=False),
        sa.Column("schema_version", sa.BigInteger(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "recorded_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("observation_id", sa.Uuid(), nullable=True),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.CheckConstraint("aggregate_version >= 0"),
        sa.CheckConstraint("schema_version > 0"),
        sa.ForeignKeyConstraint(
            ["aggregate_id"],
            ["aggregate_streams.aggregate_id"],
        ),
        sa.PrimaryKeyConstraint("aggregate_id", "aggregate_version"),
        sa.UniqueConstraint("event_id"),
    )

    op.create_index(
        "ix_domain_events_observation",
        "domain_events",
        ["observation_id", "aggregate_id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_table("domain_events")
    op.drop_table("aggregate_streams")
