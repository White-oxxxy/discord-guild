from sqlalchemy import CheckConstraint
from sqlalchemy.orm import Mapped, mapped_column

from src.infra.db.models.base import Int64, TimedBaseModel


class KafkaCheckpointModel(TimedBaseModel):
    __tablename__ = "kafka_checkpoints"

    cluster_id: Mapped[str] = mapped_column(primary_key=True)
    topic_id: Mapped[str] = mapped_column(primary_key=True)
    consumer_group: Mapped[str] = mapped_column(primary_key=True)
    partition: Mapped[Int64] = mapped_column(primary_key=True)

    topic: Mapped[str]
    next_offset: Mapped[Int64]
    ownership_epoch: Mapped[Int64]

    __table_args__ = (
        CheckConstraint(
            "trim(cluster_id) <> '' AND trim(topic_id) <> '' "
            "AND trim(topic) <> '' AND trim(consumer_group) <> ''",
            name="ck_kafka_checkpoint_source",
        ),
        CheckConstraint(
            '"partition" BETWEEN 0 AND 2147483647 '
            "AND next_offset >= 0 AND ownership_epoch >= 0",
            name="ck_kafka_checkpoint_counters",
        ),
    )
