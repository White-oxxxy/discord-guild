import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace

import pytest
from aiokafka import AIOKafkaConsumer
from aiokafka import TopicPartition as Partition
from confluent_kafka import Producer
from dishka import AsyncContainer
from faststream.confluent import KafkaBroker, Topic, TopicPartition
from sqlalchemy import select

from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.inbox_outbox.processors.receipt import KafkaInboxWriter
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.factory import KafkaBrokerFactory
from src.infra.adapters.message_broker.intake import QuarantineIntake
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.adapters.message_broker.subscriber import KafkaConsumer
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.session import WriteSession


@asynccontextmanager
async def _subscription(
    app: AsyncContainer, kafka: str, group: str, topic: str
) -> AsyncIterator[KafkaConsumer]:
    broker = await app.get(KafkaBroker)
    assignment = await app.get(KafkaAssignment)
    KafkaBrokerFactory.configure_consumer(broker, assignment)
    client = broker.config.broker_config.builder(
        Topic(topic),
        partitions=(),
        bootstrap_servers=kafka,
        group_id=group,
        enable_auto_commit=False,
        allow_auto_create_topics=False,
        on_assign=assignment.assign,
        on_revoke=assignment.revoke,
        on_lost=assignment.revoke,
    )
    assert isinstance(client, KafkaConsumer)

    try:
        await client.start()
        yield client
    finally:
        await client.stop()


@pytest.mark.parametrize("transport_generation", [".g16"])
async def test_consumer_restart_after_database_commit_before_kafka_ack(
    kafka: str,
    positioned_incoming_group: str,
    consumer_app: AsyncContainer,
    collector_record: KafkaRecord,
) -> None:
    record = collector_record
    topic = record.topic
    target = Partition(topic, record.partition)
    source = KafkaCheckpointConvertor.to_partition(record)
    native = KafkaRecordCodec().decode(record)
    producer = Producer({"bootstrap.servers": kafka})
    producer.produce(
        topic, record.payload, key=record.key, headers=native.headers(), partition=0
    )
    assert await asyncio.to_thread(producer.flush, 10) == 0

    assignment = await consumer_app.get(KafkaAssignment)
    decoder = await consumer_app.get(CollectorRecordDecoder)
    deliveries = select(InboxDeliveryModel.subscription, InboxDeliveryModel.id)
    group = positioned_incoming_group

    async with AIOKafkaConsumer(bootstrap_servers=kafka, group_id=group) as offsets:
        original = {}

        for attempt in (1, 2):
            async with (
                _subscription(consumer_app, kafka, group, topic) as client,
                consumer_app() as request,
            ):
                intake = await request.get(QuarantineIntake)
                store = await request.get(KafkaCheckpointStore)
                writer = await request.get(KafkaInboxWriter)
                session = await request.get(WriteSession)

                async with asyncio.timeout(20):
                    message = await client.getone()

                    while message is None:
                        message = await client.getone()

                generation = await assignment.admit(topic, record.partition)
                received = intake.capture(message, generation)
                assert received == record
                event = await decoder.decode(message)

                async with session.begin():
                    if attempt == 1:
                        previous = await store.initialize(source)
                    else:
                        previous = await store.read(source)
                        assert previous is not None
                        assert previous.next_offset == 1

                    owner = await store.acquire(previous)

                confirmed = await writer.write(received, event, expected=owner)
                assert confirmed == replace(owner, next_offset=1)
                assert confirmed.ownership_epoch == attempt

                async with session.begin():
                    rows = await session.execute(deliveries)
                    saved = {item.subscription: item.id for item in rows}

                assert await offsets.committed(target) == 0

                if attempt == 1:
                    original = saved
                    assert set(original) == {
                        InboxSubscription.COMMAND,
                        InboxSubscription.EVIDENCE,
                    }
                    continue

                assert saved == original
                assignment.check(generation, partition=(topic, record.partition))
                await client.store_offsets(
                    TopicPartition(topic, record.partition, confirmed.next_offset)
                )
                await client.commit(asynchronous=False)

        assert await offsets.committed(target) == 1
