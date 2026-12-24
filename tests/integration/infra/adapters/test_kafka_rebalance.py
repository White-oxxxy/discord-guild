import asyncio
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic
from faststream import AckPolicy
from faststream.confluent import KafkaMessage
from faststream.confluent.message import KafkaMessage as NativeKafkaMessage

from src.infra.adapters.message_broker.factory import KafkaBrokerFactory
from src.infra.adapters.message_broker.settings import KafkaSettings


async def test_lost_partition_during_ack_replays_before_new_owner_commit(
    kafka: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    topic = f"rebalance-{uuid4()}"
    group = str(uuid4())
    admin = AdminClient({"bootstrap.servers": kafka})
    future = admin.create_topics([NewTopic(topic, 1, 1)])[topic]
    await asyncio.to_thread(future.result, timeout=10)

    settings = KafkaSettings(
        security_protocol="PLAINTEXT", bootstrap_servers=(kafka,), group_id=group
    )
    broker = KafkaBrokerFactory(_settings=settings).create(outgoing=True)
    successor = Consumer(
        {
            "bootstrap.servers": kafka,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "partition.assignment.strategy": "roundrobin",
        }
    )
    paused = asyncio.Event()
    release = asyncio.Event()
    lost = asyncio.Event()
    loop = asyncio.get_running_loop()
    ack = NativeKafkaMessage.ack

    async def delayed_ack(message: NativeKafkaMessage) -> None:
        paused.set()
        await release.wait()
        await ack(message)

    monkeypatch.setattr(NativeKafkaMessage, "ack", delayed_ack)

    def revoked(consumer: Consumer, partitions: list[TopicPartition]) -> None:
        if partitions:
            loop.call_soon_threadsafe(lost.set)

    @broker.subscriber(
        topic,
        group_id=group,
        auto_offset_reset="earliest",
        ack_policy=AckPolicy.NACK_ON_ERROR,
        no_reply=True,
        session_timeout_ms=6000,
        heartbeat_interval_ms=1500,
        max_poll_interval_ms=7500,
        on_lost=revoked,
        on_revoke=revoked,
    )
    async def receive(message: KafkaMessage) -> None:
        record = message.raw_message
        assert not isinstance(record, tuple)
        assert record.offset() == 0

    try:
        await broker.start()
        await broker.publish(b"first", topic=topic)
        await asyncio.wait_for(paused.wait(), timeout=12)
        successor.subscribe([topic])
        record = await asyncio.to_thread(successor.poll, 25)
        assert record is not None and record.error() is None
        assert record.offset() == 0 and record.value() == b"first"
        release.set()
        await asyncio.wait_for(lost.wait(), timeout=12)
        await broker.stop()
        partitions = [TopicPartition(topic, 0)]
        before = await asyncio.to_thread(successor.committed, partitions, 5)
        assert before[0].offset < 0
        await asyncio.to_thread(successor.commit, message=record, asynchronous=False)
        after = await asyncio.to_thread(successor.committed, partitions, 5)
        assert after[0].offset == 1
    finally:
        release.set()
        await broker.stop()
        await asyncio.to_thread(successor.close)
