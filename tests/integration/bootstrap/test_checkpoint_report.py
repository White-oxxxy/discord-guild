import asyncio
from unittest.mock import patch

import pytest
from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient

from src.bootstrap.checkpoint_report import assess
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    StaleKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord
from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.partitions.reader import KafkaGroupReader
from src.infra.adapters.message_broker.partitions.recovery import (
    OffsetRelation,
    OffsetState,
)
from src.infra.adapters.message_broker.partitions.types import KafkaPosition
from tests.factories.kafka import advance_start, set_group_positions


@pytest.mark.parametrize("transport_generation", [".g71"])
async def test_deleted_group_and_retention_are_independent(
    kafka: str,
    initialized_incoming_group: str,
    collector_record: KafkaRecord,
) -> None:
    group = initialized_incoming_group
    topic = collector_record.topic
    producer = Producer({"bootstrap.servers": kafka})
    producer.produce(topic, b"record", partition=0)
    assert await asyncio.to_thread(producer.flush, 10) == 0

    await asyncio.to_thread(
        set_group_positions, kafka, group, [TopicPartition(topic, 0, 1)]
    )
    report = await assess(group)
    assert len(report) == 2
    assert report == await assess(group)
    item = next(row for row in report if row.source.topic == topic)
    assert item.relation == OffsetRelation.KAFKA_AHEAD
    assert item.next_offset == item.ownership_epoch == 0
    assert item.position.committed == 1

    admin = AdminClient({"bootstrap.servers": kafka})
    await asyncio.to_thread(admin.delete_consumer_groups([group])[group].result, 10)
    await asyncio.to_thread(advance_start, kafka, topic, 1)

    missing = await assess(group)
    assert all(row.kafka_state == OffsetState.MISSING for row in missing)
    assert all(row.ownership_epoch == row.next_offset == 0 for row in missing)
    assert {row.source.topic: row.database_state for row in missing}[
        topic
    ] == OffsetState.EXPIRED
    assert sum(row.database_state == OffsetState.AVAILABLE for row in missing) == 1
    assert missing == await assess(group)


@pytest.mark.parametrize("transport_generation", [".g72"])
async def test_report_does_not_initialize_missing_checkpoints(
    positioned_incoming_group: str,
) -> None:
    group = positioned_incoming_group
    with pytest.raises(KafkaTopologyMismatchException):
        await assess("other")

    report = await assess(group)
    assert len(report) == 2
    assert all(row.database_state == OffsetState.MISSING for row in report)
    assert report == await assess(group)

    key = (report[0].source.topic, 0)
    before = {key: KafkaPosition(committed=0, earliest=0, end=1)}
    after = {key: KafkaPosition(committed=1, earliest=0, end=1)}

    with (
        patch.object(KafkaGroupReader, "positions", side_effect=[before, after]),
        pytest.raises(StaleKafkaCheckpointException),
    ):
        await assess(group)
