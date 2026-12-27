"""Persist Kafka receipt positions and partition ownership epochs"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from alembic.util.exc import CommandError

revision: str = "0029"
down_revision: str | Sequence[str] | None = "0028"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "kafka_checkpoints",
        sa.Column("cluster_id", sa.String(), nullable=False),
        sa.Column("topic_id", sa.String(), nullable=False),
        sa.Column("consumer_group", sa.String(), nullable=False),
        sa.Column("partition", sa.BigInteger(), nullable=False),
        sa.Column("topic", sa.String(), nullable=False),
        sa.Column("next_offset", sa.BigInteger(), nullable=False),
        sa.Column("ownership_epoch", sa.BigInteger(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(), server_default=sa.text("now()"), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(), server_default=sa.text("now()"), nullable=False
        ),
        sa.PrimaryKeyConstraint(
            "cluster_id", "topic_id", "consumer_group", "partition"
        ),
        sa.CheckConstraint(
            "trim(cluster_id) <> '' AND trim(topic_id) <> '' "
            "AND trim(topic) <> '' AND trim(consumer_group) <> ''",
            name="ck_kafka_checkpoint_source",
        ),
        sa.CheckConstraint(
            '"partition" BETWEEN 0 AND 2147483647 '
            "AND next_offset >= 0 AND ownership_epoch >= 0",
            name="ck_kafka_checkpoint_counters",
        ),
    )


def downgrade() -> None:
    if op.get_bind().scalar(sa.text("SELECT EXISTS (SELECT 1 FROM kafka_checkpoints)")):
        raise CommandError("Cannot drop nonempty Kafka checkpoints")

    op.drop_table("kafka_checkpoints")
