import asyncio
from functools import partial

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from confluent_kafka import Consumer, Producer
from confluent_kafka import TopicPartition as NativePartition
from dishka import AsyncContainer
from faststream.confluent import KafkaBroker
from faststream.confluent.message import KafkaMessage
from sqlalchemy import select

from src.bootstrap.consumer import start_consumer
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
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
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.session import WriteSession


@pytest.mark.parametrize(
    ("transport_generation", "stage", "successor_epoch"),
    [
        (".g21", "before_read", 1),
        (".g22", "after_verification", 1),
        (".g23", "after_claim", 2),
        (".g24", "before_ack", 2),
    ],
)
async def test_late_owner_cannot_supersede_the_successor(
    kafka: str,
    initialized_incoming_group: str,
    consumer_app: AsyncContainer,
    collector_record: KafkaRecord,
    queue_request: AsyncContainer,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
    successor_epoch: int,
) -> None:
    group = initialized_incoming_group
    source = KafkaCheckpointConvertor.to_partition(collector_record)
    target = TopicPartition(source.topic, source.partition)
    store = await queue_request.get(KafkaCheckpointStore)
    session = await queue_request.get(WriteSession)
    first = await consumer_app.get(KafkaAssignment)
    broker = await consumer_app.get(KafkaBroker)
    subscribe = partial(
        broker.subscriber,
        session_timeout_ms=6000,
        heartbeat_interval_ms=1500,
        max_poll_interval_ms=7500,
    )
    monkeypatch.setattr(broker, "subscriber", subscribe)

    paused = asyncio.Event()
    release = asyncio.Event()
    revoked = asyncio.Event()
    loop = asyncio.get_running_loop()
    revoke = KafkaAssignment.revoke

    def observe_revoke(
        assignment: KafkaAssignment,
        client: Consumer,
        partitions: list[NativePartition],
    ) -> None:
        revoke(assignment, client, partitions)

        if assignment is first and NativePartition(source.topic, 0) in partitions:
            loop.call_soon_threadsafe(revoked.set)

    monkeypatch.setattr(KafkaAssignment, "revoke", observe_revoke)

    async def delay(point: str) -> None:
        if stage == point and not paused.is_set():
            paused.set()
            await release.wait()

    acquire = KafkaOwnership.acquire
    positions = KafkaGroupReader.positions
    ack = KafkaMessage.ack

    async def delayed_acquire(
        owner: KafkaOwnership,
        generation: int,
        member: str,
        keys: tuple[PartitionKey, ...],
    ) -> dict[PartitionKey, KafkaGrant]:
        await delay("before_read")
        result = await acquire(owner, generation, member, keys)
        await delay("after_claim")
        return result

    async def delayed_positions(
        reader: KafkaGroupReader,
        *,
        member: str | None = None,
        keys: tuple[PartitionKey, ...] = (),
    ) -> dict[PartitionKey, KafkaPosition]:
        result = await positions(reader, member=member, keys=keys)
        await delay("after_verification")
        return result

    async def delayed_ack(message: KafkaMessage) -> None:
        await delay("before_ack")
        await ack(message)

    monkeypatch.setattr(KafkaOwnership, "acquire", delayed_acquire)
    monkeypatch.setattr(KafkaGroupReader, "positions", delayed_positions)
    monkeypatch.setattr(KafkaMessage, "ack", delayed_ack)

    native = KafkaRecordCodec().decode(collector_record)
    producer = Producer({"bootstrap.servers": kafka})

    for _ in range(2):
        producer.produce(
            source.topic,
            native.value(),
            key=native.key(),
            headers=native.headers(),
            partition=0,
        )

    assert await asyncio.to_thread(producer.flush, 10) == 0

    async with AIOKafkaConsumer(bootstrap_servers=kafka, group_id=group) as offsets:
        await start_consumer(consumer_app)

        try:
            await asyncio.wait_for(paused.wait(), timeout=15)
            assert await offsets.committed(target) == 0

            async with create_container(process="consumer") as second:
                await start_consumer(second)

                async with asyncio.timeout(30):
                    while await offsets.committed(target) != 2:
                        await asyncio.sleep(0.1)

                assert not revoked.is_set()

                async with session.begin():
                    claimed = await store.read(source)
                    assert claimed is not None
                    assert claimed.ownership_epoch == successor_epoch
                    assert claimed.next_offset == 2
                    original = set(await session.scalars(select(InboxDeliveryModel.id)))
                    assert len(original) == 2

                release.set()
                await asyncio.wait_for(revoked.wait(), timeout=15)
                assert await offsets.committed(target) == 2

            async with asyncio.timeout(30):
                while True:
                    try:
                        generation = await first.admit(source.topic, source.partition)
                        epoch = first.epoch(
                            generation, (source.topic, source.partition)
                        )
                        if epoch > successor_epoch:
                            break

                    except KafkaTopologyMismatchException:
                        pass

                    await asyncio.sleep(0.1)

            async with session.begin():
                current = await store.read(source)
                assert current is not None
                assert current.ownership_epoch == epoch
                assert current.next_offset == 2
                assert (
                    set(await session.scalars(select(InboxDeliveryModel.id)))
                    == original
                )

            assert await offsets.committed(target) == 2

        finally:
            release.set()
