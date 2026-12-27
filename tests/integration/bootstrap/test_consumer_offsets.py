import asyncio

import pytest
from aiokafka import AIOKafkaConsumer
from aiokafka import TopicPartition as Partition
from confluent_kafka import Consumer, Message, Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from dishka import AsyncContainer
from faststream.confluent import KafkaBroker
from sqlalchemy import select

from src.bootstrap.consumer import start_consumer
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.consumer import CollectorConsumer
from src.infra.adapters.message_broker.exception import (
    KafkaMetadataUnavailableException,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.topology import KafkaRoutes
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import KafkaQuarantineModel
from src.infra.db.session import WriteSession
from tests.factories.kafka import advance_start, set_group_positions

pytestmark = pytest.mark.parametrize("transport_partitions", [2])


async def _publish(producer: Producer, record: Message, partition: int) -> None:
    topic = record.topic()
    assert topic is not None

    producer.produce(
        topic,
        value=record.value(),
        key=record.key(),
        headers=record.headers(),
        partition=partition,
    )
    assert await asyncio.to_thread(producer.flush, 10) == 0


async def _wait_for_commit(
    offsets: AIOKafkaConsumer, partition: Partition, position: int
) -> None:
    async with asyncio.timeout(20):
        while await offsets.committed(partition) != position:
            await asyncio.sleep(0.05)


async def _wait_for_block(assignment: KafkaAssignment, topic: str) -> None:
    async with asyncio.timeout(20):
        while not assignment.blocked(topic, 0):
            await asyncio.sleep(0.05)


async def _check_inbox(session: WriteSession) -> None:
    async with session.begin():
        assert await session.scalar(select(KafkaQuarantineModel.id)) is None
        deliveries = await session.scalars(select(InboxDeliveryModel.subscription))
        assert sorted(deliveries) == sorted(
            [InboxSubscription.COMMAND, InboxSubscription.EVIDENCE]
        )


@pytest.mark.parametrize(
    ("transport_generation", "position"),
    [(".g10", None), (".g11", 0), (".g12", 5), (".g17", 1)],
    ids=["missing", "expired", "out-of-range", "reset-to-end"],
)
async def test_consumer_blocks_only_invalid_position(
    kafka: str,
    initialized_incoming_group: str,
    consumer_app: AsyncContainer,
    collector_record: KafkaRecord,
    queue_request: AsyncContainer,
    position: int | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    incoming_group = initialized_incoming_group
    topic = collector_record.topic
    blocked = Partition(topic, 0)
    healthy = Partition(topic, 1)
    assignment = await consumer_app.get(KafkaAssignment)
    routes = await consumer_app.get(KafkaRoutes)
    positions = [
        TopicPartition(name, index, 0)
        for name in routes.topics
        for index in (0, 1)
        if (name, index) != (topic, 0)
    ]

    if position is not None:
        positions.append(TopicPartition(topic, 0, position))

    if position is None:
        admin = AdminClient({"bootstrap.servers": kafka})
        await asyncio.to_thread(
            admin.delete_consumer_groups([incoming_group])[incoming_group].result, 10
        )

    await asyncio.to_thread(set_group_positions, kafka, incoming_group, positions)

    producer = Producer({"bootstrap.servers": kafka})
    native = KafkaRecordCodec().decode(collector_record)
    if position == 1:
        await _publish(producer, native, 0)

    if position == 0:
        await _publish(producer, native, 0)
        await asyncio.to_thread(advance_start, kafka, topic, 1)

    async with AIOKafkaConsumer(
        bootstrap_servers=kafka, group_id=incoming_group
    ) as offsets:
        await start_consumer(consumer_app)
        await _wait_for_block(assignment, topic)

        await _publish(producer, native, 0)
        await _publish(producer, native, 1)
        await _wait_for_commit(offsets, healthy, 1)

        assert await offsets.committed(blocked) == position
        assert not assignment.blocked(topic, 1)

        failures = [
            item
            for item in caplog.records
            if getattr(item, "operation", None) == "kafka_offset"
        ]
        assert len(failures) == 1
        assert vars(failures[0])["topic"] == topic
        assert vars(failures[0])["partition"] == 0
        assert vars(failures[0])["offset"] == position

        if position == 1:
            assert vars(failures[0])["outcome"] == "ahead"
            assert vars(failures[0])["next_offset"] == 0

        session = await queue_request.get(WriteSession)
        await _check_inbox(session)

        if position is not None:
            return

        broker = await consumer_app.get(KafkaBroker)
        await broker.stop()
        assert not assignment.blocked(topic, 0)

        await asyncio.to_thread(
            set_group_positions, kafka, incoming_group, [TopicPartition(topic, 0, 0)]
        )

        async with create_container(process="consumer") as restored:
            await start_consumer(restored)
            await _wait_for_commit(offsets, blocked, 1)
            assert await offsets.committed(healthy) == 1

            await _check_inbox(session)


@pytest.mark.parametrize("transport_generation", [".g13"])
async def test_retention_during_retry_cannot_skip_a_failed_record(
    kafka: str,
    initialized_incoming_group: str,
    consumer_app: AsyncContainer,
    collector_record: KafkaRecord,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    topic = collector_record.topic
    assignment = await consumer_app.get(KafkaAssignment)
    consume = CollectorConsumer.consume
    attempts: list[int | None] = []

    async def expire_before_nack(
        consumer: CollectorConsumer, record: Message, *, generation: int
    ) -> None:
        if record.partition() == 0:
            attempts.append(record.offset())
            await asyncio.to_thread(advance_start, kafka, topic, 1)
            raise KafkaMetadataUnavailableException()

        await consume(consumer, record, generation=generation)

    monkeypatch.setattr(CollectorConsumer, "consume", expire_before_nack)
    producer = Producer({"bootstrap.servers": kafka})
    native = KafkaRecordCodec().decode(collector_record)
    await _publish(producer, native, 0)
    await _publish(producer, native, 0)

    async with AIOKafkaConsumer(
        bootstrap_servers=kafka, group_id=initialized_incoming_group
    ) as offsets:
        await start_consumer(consumer_app)
        await _wait_for_block(assignment, topic)

        await _publish(producer, native, 1)
        await _wait_for_commit(offsets, Partition(topic, 1), 1)
        assert await offsets.committed(Partition(topic, 0)) == 0
        assert attempts == [0]


@pytest.mark.parametrize(
    ("transport_generation", "keep_owner"),
    [(".g14", False), (".g15", True)],
    ids=["different-owner", "same-owner"],
)
async def test_consumer_rechecks_expired_position_after_rebalance(
    kafka: str,
    initialized_incoming_group: str,
    consumer_app: AsyncContainer,
    collector_record: KafkaRecord,
    monkeypatch: pytest.MonkeyPatch,
    keep_owner: bool,
) -> None:
    topic = collector_record.topic
    producer = Producer({"bootstrap.servers": kafka})
    native = KafkaRecordCodec().decode(collector_record)
    await _publish(producer, native, 0)
    await asyncio.to_thread(advance_start, kafka, topic, 1)

    loop = asyncio.get_running_loop()
    assignments: asyncio.Queue[tuple[KafkaAssignment, int]] = asyncio.Queue()
    assign = KafkaAssignment.assign

    def track_assignment(
        owner: KafkaAssignment, client: Consumer, partitions: list[TopicPartition]
    ) -> None:
        assign(owner, client, partitions)

        if TopicPartition(topic, 0) in partitions:
            loop.call_soon_threadsafe(assignments.put_nowait, (owner, len(partitions)))

    async def wait_for_owner(count: int) -> KafkaAssignment:
        async with asyncio.timeout(20):
            while True:
                owner, size = await assignments.get()

                if size == count:
                    await _wait_for_block(owner, topic)
                    return owner

    monkeypatch.setattr(KafkaAssignment, "assign", track_assignment)
    await start_consumer(consumer_app)
    first = await consumer_app.get(KafkaAssignment)
    assert await wait_for_owner(4) is first

    async with (
        create_container(process="consumer") as other,
        AIOKafkaConsumer(
            bootstrap_servers=kafka, group_id=initialized_incoming_group
        ) as offsets,
    ):
        await start_consumer(other)
        second = await other.get(KafkaAssignment)
        owner = await wait_for_owner(2)

        if (owner is first) == keep_owner:
            stopping, remaining = other, first
        else:
            stopping, remaining = consumer_app, second

        broker = await stopping.get(KafkaBroker)
        await broker.stop()
        assert await wait_for_owner(4) is remaining
        assert (owner is remaining) == keep_owner

        await _publish(producer, native, 0)
        await _publish(producer, native, 1)
        await _wait_for_commit(offsets, Partition(topic, 1), 1)

        assert await offsets.committed(Partition(topic, 0)) == 0
        assert remaining.blocked(topic, 0)
