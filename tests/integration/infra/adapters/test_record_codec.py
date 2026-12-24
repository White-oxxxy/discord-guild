import asyncio
from uuid import uuid4

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from confluent_kafka import Consumer, Message, Producer, TopicPartition
from dishka import AsyncContainer

from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, ProcessingBarrier
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.db.session import WriteSession


def _read_record(kafka: str, topic: str, group: str) -> Message:
    producer = Producer({"bootstrap.servers": kafka})
    producer.produce(
        topic,
        key=b"",
        value=b"\xff\x00",
        headers=[("x", b"\x80"), ("x", None), ("x", b""), ("source", b"\x00")],
    )
    assert producer.flush(10) == 0

    consumer = Consumer(
        {"bootstrap.servers": kafka, "group.id": group, "enable.auto.commit": False}
    )
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        message = consumer.poll(10)
        assert message is not None and message.error() is None

        return message
    finally:
        consumer.close()


async def test_native_headers_survive_kafka_quarantine_and_replay(
    kafka: str, queue_request: AsyncContainer
) -> None:
    topic = f"quarantine-{uuid4()}"
    group = str(uuid4())
    admin = AIOKafkaAdminClient(bootstrap_servers=kafka)
    try:
        await admin.start()
        await admin.create_topics([NewTopic(topic, 1, 1)])
    finally:
        await admin.close()

    message = await asyncio.to_thread(_read_record, kafka, topic, group)
    codec = KafkaRecordCodec()
    record = codec.encode(
        message, cluster_id="cluster", topic_id="generation", consumer_group=group
    )

    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    barriers = (ProcessingBarrier(scope=BarrierScope.PARTITION),)

    async with session.begin():
        entry = await quarantine.register(
            record, error_code="invalid", barriers=barriers
        )

    async with session.begin():
        saved = await quarantine.get(entry.id)
        assert saved is not None
        restored = codec.decode(saved.record)
        assert restored.topic() == topic
        assert restored.partition() == restored.offset() == 0
        assert restored.key() == b""
        assert restored.value() == b"\xff\x00"
        assert restored.headers() == [
            ("x", b"\x80"),
            ("x", None),
            ("x", b""),
            ("source", b"\x00"),
        ]

        replay = codec.encode(
            restored, cluster_id="cluster", topic_id="generation", consumer_group=group
        )
        assert (
            await quarantine.register(replay, error_code="repeat", barriers=barriers)
            == entry
        )
