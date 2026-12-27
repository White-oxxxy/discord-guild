import pytest

from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint
from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.adapters.message_broker.exception import (
    KafkaMetadataUnavailableException,
)
from src.infra.adapters.message_broker.partitions.recovery import assess_partition
from src.infra.adapters.message_broker.partitions.types import KafkaPosition
from tests.factories.quarantine_record import kafka_record


@pytest.mark.parametrize(
    ("committed", "offset", "kafka_state", "database_state", "relation"),
    [
        (None, None, "missing", "missing", "unknown"),
        (None, 1, "missing", "available", "unknown"),
        (1, None, "available", "missing", "unknown"),
        (0, 0, "expired", "expired", "aligned"),
        (0, 2, "expired", "available", "kafka_behind"),
        (1, 3, "available", "available", "kafka_behind"),
        (3, 3, "available", "available", "aligned"),
        (3, 0, "available", "expired", "kafka_ahead"),
        (3, 4, "available", "beyond_end", "kafka_behind"),
        (4, 1, "beyond_end", "available", "kafka_ahead"),
    ],
)
def test_assessment_retains_both_boundaries(
    committed: int | None,
    offset: int | None,
    kafka_state: str,
    database_state: str,
    relation: str,
) -> None:
    source = KafkaCheckpointConvertor.to_partition(kafka_record())
    position = KafkaPosition(committed=committed, earliest=1, end=3)
    checkpoint = None

    if offset is not None:
        checkpoint = KafkaCheckpoint(
            source=source, next_offset=offset, ownership_epoch=7
        )

    result = assess_partition(source, position, checkpoint)

    assert result.kafka_state == kafka_state
    assert result.database_state == database_state
    assert result.relation == relation
    assert result.ownership_epoch == (7 if checkpoint else None)


@pytest.mark.parametrize(("start", "end"), [(-1, 1), (2, 1)])
def test_invalid_boundaries_stop_assessment(start: int, end: int) -> None:
    source = KafkaCheckpointConvertor.to_partition(kafka_record())
    position = KafkaPosition(committed=None, earliest=start, end=end)

    with pytest.raises(KafkaMetadataUnavailableException):
        assess_partition(source, position, None)
