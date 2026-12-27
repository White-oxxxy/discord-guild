import asyncio
from unittest.mock import patch

import pytest
from aiokafka import AIOKafkaConsumer
from aiokafka import TopicPartition as Partition
from confluent_kafka import Producer, TopicPartition
from dishka import AsyncContainer
from faststream.confluent.message import KafkaMessage
from sqlalchemy import select

from src.bootstrap.checkpoint_report import assess
from src.bootstrap.checkpoints import initialize
from src.bootstrap.consumer import start_consumer
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    InvalidKafkaCheckpointException,
    StaleKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.exception import KafkaTopologyMismatchException
from src.infra.adapters.message_broker.partitions.ownership import KafkaOwnership
from src.infra.adapters.message_broker.partitions.reader import KafkaGroupReader
from src.infra.adapters.message_broker.partitions.types import (
    KafkaGrant,
    KafkaPosition,
    PartitionKey,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.db.models.checkpoint import KafkaCheckpointModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.session import WriteSession
from tests.factories.kafka import set_group_positions


@pytest.mark.parametrize("transport_generation", [".g18"])
async def test_empty_partition_requires_explicit_database_initialization(
    positioned_incoming_group: str,
    consumer_app: AsyncContainer,
    collector_record: KafkaRecord,
    queue_request: AsyncContainer,
) -> None:
    assignment = await consumer_app.get(KafkaAssignment)
    group = positioned_incoming_group
    session = await queue_request.get(WriteSession)
    await start_consumer(consumer_app)

    async with asyncio.timeout(15):
        while not assignment.blocked(collector_record.topic, 0):
            await asyncio.sleep(0.05)

    with pytest.raises(KafkaTopologyMismatchException):
        await initialize(group)

    with pytest.raises(KafkaTopologyMismatchException):
        await assess(group)

    async with session.begin():
        assert await session.scalar(select(KafkaCheckpointModel.topic)) is None
        assert await session.scalar(select(InboxDeliveryModel.id)) is None


@pytest.mark.parametrize("transport_generation", [".g19"])
async def test_initializer_refuses_partial_nonzero_and_repeated_setup(
    kafka: str,
    incoming_group: str,
    collector_record: KafkaRecord,
    queue_request: AsyncContainer,
) -> None:
    session = await queue_request.get(WriteSession)
    group = incoming_group
    topic = collector_record.topic

    with pytest.raises(KafkaTopologyMismatchException):
        await initialize("other")

    await asyncio.to_thread(
        set_group_positions, kafka, group, [TopicPartition(topic, 0, 0)]
    )

    with pytest.raises(InvalidKafkaCheckpointException):
        await initialize(group)

    coverage = "discord.collector.coverage.v1.g19"
    await asyncio.to_thread(
        set_group_positions, kafka, group, [TopicPartition(coverage, 0, 1)]
    )

    with pytest.raises(InvalidKafkaCheckpointException):
        await initialize(group)

    async with session.begin():
        assert await session.scalar(select(KafkaCheckpointModel.topic)) is None

    await asyncio.to_thread(
        set_group_positions, kafka, group, [TopicPartition(coverage, 0, 0)]
    )
    await initialize(group)

    with pytest.raises(StaleKafkaCheckpointException):
        await initialize(group)

    async with session.begin():
        rows = list(await session.scalars(select(KafkaCheckpointModel)))
        assert {item.topic for item in rows} == {topic, coverage}
        assert all(item.next_offset == item.ownership_epoch == 0 for item in rows)


@pytest.mark.parametrize("transport_generation", [".g20"])
async def test_live_assignment_rechecks_after_lost_claim_and_replays_before_ack(
    kafka: str,
    initialized_incoming_group: str,
    collector_record: KafkaRecord,
    queue_request: AsyncContainer,
) -> None:
    group = initialized_incoming_group
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)
    source = KafkaCheckpointConvertor.to_partition(collector_record)
    target = Partition(source.topic, source.partition)
    native = KafkaRecordCodec().decode(collector_record)
    producer = Producer({"bootstrap.servers": kafka})
    producer.produce(
        source.topic,
        native.value(),
        key=native.key(),
        headers=native.headers(),
        partition=0,
    )
    assert await asyncio.to_thread(producer.flush, 10) == 0

    acquire = KafkaOwnership.acquire
    verify = KafkaGroupReader._verify_group
    claims: list[int] = []
    received = asyncio.Event()

    async def lose_first_result(
        ownership: KafkaOwnership,
        generation: int,
        member: str,
        keys: tuple[PartitionKey, ...],
    ) -> dict[PartitionKey, KafkaGrant]:
        grants = await acquire(ownership, generation, member, keys)
        claims.append(grants[source.topic, source.partition].epoch)

        if len(claims) == 1:
            raise ConnectionError()

        return grants

    async def lose_ack(message: KafkaMessage) -> None:
        received.set()

    async with AIOKafkaConsumer(bootstrap_servers=kafka, group_id=group) as offsets:
        with (
            patch.object(KafkaMessage, "ack", lose_ack),
            patch.object(KafkaOwnership, "acquire", lose_first_result),
            patch.object(
                KafkaGroupReader, "_verify_group", autospec=True, side_effect=verify
            ) as checks,
        ):
            async with create_container(process="consumer") as first:
                await start_consumer(first)
                await asyncio.wait_for(received.wait(), timeout=20)

            assert claims == [1, 2]
            assert checks.call_count == 2

        assert await offsets.committed(target) == 0

        async with session.begin():
            before = await store.read(source)
            assert before is not None
            assert before.next_offset == 1
            assert before.ownership_epoch == 2
            original = set(await session.scalars(select(InboxDeliveryModel.id)))
            assert len(original) == 2

        async with create_container(process="consumer") as second:
            await start_consumer(second)

            async with asyncio.timeout(20):
                while await offsets.committed(target) != 1:
                    await asyncio.sleep(0.05)

        async with session.begin():
            after = await store.read(source)
            assert after is not None
            assert after.next_offset == 1
            assert after.ownership_epoch == 3
            assert set(await session.scalars(select(InboxDeliveryModel.id))) == original


@pytest.mark.parametrize("transport_generation", [".g25"])
async def test_failed_claim_rechecks_the_coordinator_and_rolls_back_other_epochs(
    initialized_incoming_group: str,
    collector_record: KafkaRecord,
    consumer_app: AsyncContainer,
    queue_request: AsyncContainer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = KafkaCheckpointConvertor.to_partition(collector_record)
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)
    assignment = await consumer_app.get(KafkaAssignment)
    positions = KafkaGroupReader.positions
    verified: list[str] = []

    async def concurrent_claim(
        reader: KafkaGroupReader,
        *,
        member: str | None = None,
        keys: tuple[PartitionKey, ...] = (),
    ) -> dict[PartitionKey, KafkaPosition]:
        result = await positions(reader, member=member, keys=keys)
        assert member
        verified.append(member)

        if len(verified) == 1:
            async with session.begin():
                initial = await store.read(source)
                assert initial is not None
                await store.acquire(initial)

        return result

    monkeypatch.setattr(KafkaGroupReader, "positions", concurrent_claim)
    await start_consumer(consumer_app)

    async with asyncio.timeout(15):
        while len(verified) < 2 or assignment.pending() is not None:
            await asyncio.sleep(0.05)

    assert len(verified) == 2
    assert verified[0] == verified[1]
    key = (source.topic, source.partition)
    assert assignment.epoch(await assignment.admit(*key), key) == 2

    async with session.begin():
        rows = list(await session.scalars(select(KafkaCheckpointModel)))
        assert len(rows) == 2
        assert all(row.next_offset == 0 for row in rows)
        assert sorted(row.ownership_epoch for row in rows) == [1, 2]
