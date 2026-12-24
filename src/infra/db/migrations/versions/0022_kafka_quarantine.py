"""Store rejected Kafka records and active Inbox barriers"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0022"
down_revision: str | Sequence[str] | None = "0021"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "kafka_quarantine",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("cluster_id", sa.String(), nullable=False),
        sa.Column("topic_id", sa.String(), nullable=False),
        sa.Column("topic", sa.String(), nullable=False),
        sa.Column("consumer_group", sa.String(), nullable=False),
        sa.Column("partition", sa.BigInteger(), nullable=False),
        sa.Column("offset", sa.BigInteger(), nullable=False),
        sa.Column("key", sa.LargeBinary(), nullable=True),
        sa.Column("headers", sa.LargeBinary(), nullable=False),
        sa.Column("payload", sa.LargeBinary(), nullable=True),
        sa.Column("error_code", sa.String(), nullable=False),
        sa.Column(
            "status",
            sa.Enum(
                "waiting",
                "manual",
                "admitted",
                name="ck_quarantine_status",
                native_enum=False,
                create_constraint=True,
            ),
            nullable=False,
        ),
        sa.Column("attempts", sa.BigInteger(), server_default="0", nullable=False),
        sa.Column("version", sa.BigInteger(), server_default="0", nullable=False),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("admitted_event_id", sa.Uuid(), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(), server_default=sa.text("now()"), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(), server_default=sa.text("now()"), nullable=False
        ),
        sa.CheckConstraint(
            "(status = 'waiting') = (next_attempt_at IS NOT NULL) AND (status = 'admitted') = (admitted_event_id IS NOT NULL)",
            name="ck_quarantine_state",
        ),
        sa.CheckConstraint(
            "trim(cluster_id) <> '' AND trim(topic_id) <> '' AND trim(topic) <> '' AND trim(consumer_group) <> '' AND trim(error_code) <> ''",
            name="ck_quarantine_source",
        ),
        sa.CheckConstraint(
            '"partition" >= 0 AND "offset" >= 0 AND attempts >= 0 AND version >= 0',
            name="ck_quarantine_counters",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "cluster_id",
            "topic_id",
            "consumer_group",
            "partition",
            "offset",
            name="uq_quarantine_source_position",
        ),
    )
    op.create_index(
        "ix_quarantine_ready",
        "kafka_quarantine",
        ["next_attempt_at", "id"],
        unique=False,
        postgresql_where=sa.text("status = 'waiting'"),
    )
    op.create_table(
        "inbox_processing_barriers",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("quarantine_id", sa.Uuid(), nullable=False),
        sa.Column(
            "scope",
            sa.Enum(
                "guild",
                "partition",
                "stream",
                name="ck_inbox_barrier_scope",
                native_enum=False,
                create_constraint=True,
            ),
            nullable=False,
        ),
        sa.Column("scope_key", sa.String(), server_default="", nullable=False),
        sa.Column(
            "first_blocked_position", sa.Numeric(precision=20, scale=0), nullable=True
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "(scope = 'guild' AND trim(scope_key) <> '') OR (scope <> 'guild' AND scope_key = '' AND first_blocked_position IS NULL)",
            name="ck_inbox_barrier_target",
        ),
        sa.CheckConstraint(
            "first_blocked_position BETWEEN 1 AND 18446744073709551615",
            name="ck_inbox_barrier_position",
        ),
        sa.ForeignKeyConstraint(
            ["quarantine_id"],
            ["kafka_quarantine.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "quarantine_id", "scope", "scope_key", name="uq_inbox_barrier_target"
        ),
    )
    op.create_index(
        "ix_inbox_barrier_guild",
        "inbox_processing_barriers",
        ["scope_key", "first_blocked_position"],
        unique=False,
        postgresql_where=sa.text("scope = 'guild'"),
    )


def downgrade() -> None:
    if op.get_bind().scalar(sa.text("SELECT EXISTS (SELECT 1 FROM kafka_quarantine)")):
        raise CommandError("Cannot drop a nonempty Kafka quarantine")

    op.drop_table("inbox_processing_barriers")
    op.drop_table("kafka_quarantine")
