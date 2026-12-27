import asyncio
from dataclasses import replace
from itertools import chain, repeat
from unittest.mock import patch

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from confluent_kafka import Producer
from dishka import AsyncContainer
from faststream.confluent import KafkaBroker
from faststream.confluent.message import KafkaMessage
from sqlalchemy import select

from src.bootstrap.consumer import start_consumer
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.adapters.message_broker.topology import KafkaMetadataAdapter, KafkaRoutes
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from src.infra.db.session import WriteSession


@pytest.mark.parametrize("transport_generation", [".g6"])
async def test_consumer_rejects_changed_topic_id_before_the_first_registration(
    kafka: str,
    initialized_incoming_group: str,
    consumer_app: AsyncContainer,
    collector_record: KafkaRecord,
    queue_request: AsyncContainer,
) -> None:
    routes = await consumer_app.get(KafkaRoutes)
    metadata = await consumer_app.get(KafkaMetadataAdapter)
    decoder = await consumer_app.get(CollectorRecordDecoder)
    current = await asyncio.to_thread(metadata._read, routes.topics)
    topic = collector_record.topic
    other_id = next(identity for name, identity in routes.topic_ids if name != topic)
    changed = replace(
        current,
        topics=tuple(
            replace(binding, topic_id=other_id)
            if binding.physical_name == topic
            else binding
            for binding in current.topics
        ),
    )
    partition = TopicPartition(topic, collector_record.partition)
    offsets = AIOKafkaConsumer(
        bootstrap_servers=kafka, group_id=initialized_incoming_group
    )
    session = await queue_request.get(WriteSession)
    repeated = asyncio.Event()
    nacks: list[int | None] = []
    nack = KafkaMessage.nack

    async def record_nack(message: KafkaMessage) -> None:
        raw = message.raw_message
        assert not isinstance(raw, tuple)
        await nack(message)
        nacks.append(raw.offset())

        if len(nacks) == 2:
            repeated.set()

    async with offsets:
        assert (await offsets.end_offsets([partition]))[partition] == 0

        with (
            patch.object(
                KafkaMetadataAdapter,
                "_read",
                side_effect=chain([current], repeat(changed)),
            ) as check,
            patch.object(
                CollectorRecordDecoder, "decode", wraps=decoder.decode
            ) as decode,
            patch.object(KafkaMessage, "nack", record_nack),
        ):
            await start_consumer(consumer_app)
            producer = Producer({"bootstrap.servers": kafka})
            producer.produce(topic, value=b"rejected")
            assert await asyncio.to_thread(producer.flush, 10) == 0
            await asyncio.wait_for(repeated.wait(), timeout=20)
            broker = await consumer_app.get(KafkaBroker)
            await broker.stop()

            assert nacks[:2] == [0, 0]
            assert check.call_count >= 3
            decode.assert_awaited_once()
            assert await offsets.committed(partition) == 0

    async with session.begin():
        assert await session.scalar(select(KafkaQuarantineModel.id)) is None
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert await session.scalar(select(InboxDeliveryModel.id)) is None
