from dataclasses import dataclass
from enum import StrEnum

from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint, KafkaPartition
from src.infra.adapters.message_broker.exception import (
    KafkaMetadataUnavailableException,
)
from src.infra.adapters.message_broker.partitions.types import KafkaPosition


class OffsetState(StrEnum):
    MISSING = "missing"
    EXPIRED = "expired"
    BEYOND_END = "beyond_end"
    AVAILABLE = "available"


class OffsetRelation(StrEnum):
    UNKNOWN = "unknown"
    ALIGNED = "aligned"
    KAFKA_AHEAD = "kafka_ahead"
    KAFKA_BEHIND = "kafka_behind"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class PartitionAssessment:
    source: KafkaPartition
    position: KafkaPosition
    next_offset: int | None
    ownership_epoch: int | None
    kafka_state: OffsetState
    database_state: OffsetState
    relation: OffsetRelation


def offset_state(position: KafkaPosition, offset: int | None) -> OffsetState:
    if offset is None:
        return OffsetState.MISSING

    if offset < position.earliest:
        return OffsetState.EXPIRED

    if offset > position.end:
        return OffsetState.BEYOND_END

    return OffsetState.AVAILABLE


def assess_partition(
    source: KafkaPartition,
    position: KafkaPosition,
    checkpoint: KafkaCheckpoint | None,
) -> PartitionAssessment:
    if not 0 <= position.earliest <= position.end:
        raise KafkaMetadataUnavailableException()

    next_offset = checkpoint.next_offset if checkpoint else None
    committed = position.committed
    relation = OffsetRelation.UNKNOWN

    if committed is not None and next_offset is not None:
        if committed > next_offset:
            relation = OffsetRelation.KAFKA_AHEAD
        elif committed < next_offset:
            relation = OffsetRelation.KAFKA_BEHIND
        else:
            relation = OffsetRelation.ALIGNED

    return PartitionAssessment(
        source=source,
        position=position,
        next_offset=next_offset,
        ownership_epoch=checkpoint.ownership_epoch if checkpoint else None,
        kafka_state=offset_state(position, committed),
        database_state=offset_state(position, next_offset),
        relation=relation,
    )
