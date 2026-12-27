from dataclasses import replace

import pytest

from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint, KafkaPartition
from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    InvalidKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord
from src.infra.adapters.inbox_outbox.validators.checkpoint import (
    KafkaCheckpointValidator,
)
from tests.factories.quarantine_record import kafka_record


def test_partition_identity_excludes_offset_and_payload() -> None:
    record = replace(kafka_record(), partition=4, offset=120, payload=b"private")

    assert KafkaCheckpointConvertor.to_partition(record) == KafkaPartition(
        cluster_id="cluster",
        topic_id="generation",
        topic="observations",
        consumer_group="guild",
        partition=4,
    )


@pytest.mark.parametrize(
    "source",
    [
        replace(kafka_record(), cluster_id=" "),
        replace(kafka_record(), topic_id=""),
        replace(kafka_record(), topic=" "),
        replace(kafka_record(), consumer_group=" "),
        replace(kafka_record(), partition=-1),
        replace(kafka_record(), partition=2**31),
        replace(kafka_record(), partition=False),
    ],
)
def test_invalid_checkpoint_source(source: KafkaRecord) -> None:
    with pytest.raises(InvalidKafkaCheckpointException):
        KafkaCheckpointValidator.source(KafkaCheckpointConvertor.to_partition(source))


@pytest.mark.parametrize(
    "record",
    [
        replace(kafka_record(), cluster_id="other"),
        replace(kafka_record(), topic_id="other"),
        replace(kafka_record(), topic="other"),
        replace(kafka_record(), consumer_group="other"),
        replace(kafka_record(), partition=1),
        replace(kafka_record(), partition=False),
        replace(kafka_record(), offset=True),
        replace(kafka_record(), offset=-1),
        replace(kafka_record(), offset=1),
    ],
)
def test_receipt_requires_matching_source_and_verified_position(
    record: KafkaRecord,
) -> None:
    source = KafkaCheckpointConvertor.to_partition(kafka_record())
    checkpoint = KafkaCheckpoint(source=source, next_offset=0, ownership_epoch=1)

    with pytest.raises(InvalidKafkaCheckpointException):
        KafkaCheckpointValidator.receipt(checkpoint, record)


@pytest.mark.parametrize(
    ("position", "epoch", "offset"),
    [
        (0, 0, 0),
        (0, -1, 0),
        (0, True, 0),
        (0, 2**63, 0),
        (-1, 1, -1),
        (False, 1, 0),
        (1, 1, 0),
        (1, 1, 2),
        (0, 1, False),
        (2**63 - 1, 1, 2**63 - 1),
        (2**63, 1, 2**63),
    ],
)
def test_advance_requires_a_valid_owner_and_exact_position(
    position: int, epoch: int, offset: int
) -> None:
    source = KafkaCheckpointConvertor.to_partition(kafka_record())
    checkpoint = KafkaCheckpoint(
        source=source, next_offset=position, ownership_epoch=epoch
    )

    with pytest.raises(InvalidKafkaCheckpointException):
        KafkaCheckpointValidator.advance(checkpoint, offset)
