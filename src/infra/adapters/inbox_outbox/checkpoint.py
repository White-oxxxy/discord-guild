from dataclasses import dataclass


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaPartition:
    cluster_id: str
    topic_id: str
    topic: str
    consumer_group: str
    partition: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaCheckpoint:
    source: KafkaPartition
    next_offset: int
    ownership_epoch: int
