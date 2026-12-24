import asyncio
from dataclasses import replace
from time import monotonic, sleep
from uuid import UUID, uuid4

import pytest
from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicCollection,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic
from discord_python_common.kafka import (
    KafkaIdentityMismatchException,
    KafkaMetadataSnapshot,
    KafkaTopicBinding,
    KafkaTopicMetadata,
    KafkaTopology,
    KafkaTopologyConfig,
    topic_id_from_bits,
)
from dishka import AsyncContainer

from src.domain.uuid7 import uuid7_native
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantineConflictException,
)
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    KafkaRecord,
    ProcessingBarrier,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.db.session import WriteSession


def _source_position(
    source: UUID, record: KafkaRecord
) -> tuple[UUID, str, str, int, int]:
    return source, record.topic, record.consumer_group, record.partition, record.offset


def _create_topic(admin: AdminClient, topic: str) -> None:
    deadline = monotonic() + 10

    while True:
        try:
            admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(timeout=10)
            return
        except KafkaException as error:
            if (
                error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS
                or monotonic() >= deadline
            ):
                raise

            sleep(0.1)


def _topic_id(admin: AdminClient, topic: str) -> str:
    deadline = monotonic() + 10

    while True:
        try:
            description = admin.describe_topics(TopicCollection([topic]))[topic].result(
                timeout=max(0, deadline - monotonic())
            )
            break
        except KafkaException as error:
            if (
                error.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART
                or monotonic() >= deadline
            ):
                raise

            sleep(0.1)

    identity = topic_id_from_bits(
        description.topic_id.get_most_significant_bits(),
        description.topic_id.get_least_significant_bits(),
    )
    assert identity == str(description.topic_id).replace("+", "-").replace("/", "_")

    return identity


def _read_first(kafka: str, topic: str, group: str) -> tuple[str, Message]:
    producer = Producer({"bootstrap.servers": kafka})
    producer.produce(topic, key=b"key", value=b"same", timestamp=1700000000000)
    assert producer.flush(10) == 0

    consumer = Consumer(
        {
            "bootstrap.servers": kafka,
            "group.id": group,
            "enable.auto.commit": False,
            "allow.auto.create.topics": False,
        }
    )
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        message = consumer.poll(10)
        assert message is not None and message.error() is None
        assert message.topic() == topic
        assert message.partition() == message.offset() == 0

        return consumer.cluster_id(5), message
    finally:
        consumer.close()


def _recreate_topic(kafka: str, group: str) -> tuple[str, str, str, Message, Message]:
    admin = AdminClient({"bootstrap.servers": kafka})
    topic = f"identity-{uuid4()}"
    _create_topic(admin, topic)
    original_id = _topic_id(admin, topic)
    cluster_id, original = _read_first(kafka, topic, group)
    assert (
        cluster_id
        and cluster_id == admin.describe_cluster().result(timeout=10).cluster_id
    )

    admin.delete_topics([topic])[topic].result(timeout=10)
    _create_topic(admin, topic)
    current_id = _topic_id(admin, topic)
    assert current_id != original_id

    new_cluster_id, current = _read_first(kafka, topic, group)
    assert new_cluster_id == cluster_id
    assert _topic_id(admin, topic) == current_id
    assert original.timestamp() == current.timestamp()

    return cluster_id, original_id, current_id, original, current


async def test_common_rejects_recreated_topic_before_registration(kafka: str) -> None:
    cluster_id, original_id, current_id, original, current = await asyncio.to_thread(
        _recreate_topic, kafka, str(uuid4())
    )
    topic = original.topic()
    assert topic is not None and current.topic() == topic

    binding = KafkaTopicBinding(
        logical_name="discord.collector.directory.v1",
        physical_name=topic,
        topic_id=original_id,
    )
    topology = KafkaTopology(
        KafkaTopologyConfig(cluster_id=cluster_id, bindings=(binding,)),
        required={binding.logical_name},
    )
    metadata = KafkaTopicMetadata(physical_name=topic, topic_id=original_id)
    snapshot = KafkaMetadataSnapshot(cluster_id=cluster_id, topics=(metadata,))
    topology.verify(snapshot)

    changed = replace(snapshot, topics=(replace(metadata, topic_id=current_id),))
    with pytest.raises(KafkaIdentityMismatchException):
        topology.verify(changed)

    assert topology.by_physical(topic) == binding


async def test_quarantine_distinguishes_recreated_topic_only_with_correct_generation(
    kafka: str, queue_request: AsyncContainer
) -> None:
    group = str(uuid4())
    cluster_id, original_id, current_id, original, current = await asyncio.to_thread(
        _recreate_topic, kafka, group
    )
    codec = KafkaRecordCodec()
    first = codec.encode(
        original, cluster_id=cluster_id, topic_id=original_id, consumer_group=group
    )
    second = codec.encode(
        current, cluster_id=cluster_id, topic_id=current_id, consumer_group=group
    )
    assert replace(first, topic_id=current_id) == second

    source = uuid7_native()
    assert _source_position(source, first) == _source_position(source, second)

    late_lookup = codec.encode(
        original, cluster_id=cluster_id, topic_id=current_id, consumer_group=group
    )
    cached_lookup = codec.encode(
        current, cluster_id=cluster_id, topic_id=original_id, consumer_group=group
    )
    assert late_lookup == second
    assert cached_lookup == first

    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    barriers = (ProcessingBarrier(scope=BarrierScope.PARTITION),)

    async with session.begin():
        old = await quarantine.register(first, error_code="invalid", barriers=barriers)
        new = await quarantine.register(second, error_code="invalid", barriers=barriers)
        assert old.id != new.id

        assert (
            await quarantine.register(
                late_lookup, error_code="invalid", barriers=barriers
            )
            == new
        )
        assert (
            await quarantine.register(
                cached_lookup, error_code="invalid", barriers=barriers
            )
            == old
        )


async def test_distinct_physical_names_detect_misassigned_generation(
    kafka: str, queue_request: AsyncContainer
) -> None:
    admin = AdminClient({"bootstrap.servers": kafka})
    group = str(uuid4())
    source = uuid7_native()
    codec = KafkaRecordCodec()
    logical = f"identity-{uuid4()}.v1"

    async def read_generation(generation: int) -> KafkaRecord:
        topic = f"{logical}.g{generation}"
        await asyncio.to_thread(_create_topic, admin, topic)
        topic_id = await asyncio.to_thread(_topic_id, admin, topic)
        cluster_id, message = await asyncio.to_thread(_read_first, kafka, topic, group)

        return codec.encode(
            message, cluster_id=cluster_id, topic_id=topic_id, consumer_group=group
        )

    first = await read_generation(1)
    second = await read_generation(2)
    assert first.topic_id != second.topic_id
    assert replace(first, topic=second.topic, topic_id=second.topic_id) == second
    assert _source_position(source, first) != _source_position(source, second)

    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    barriers = (ProcessingBarrier(scope=BarrierScope.PARTITION),)

    async with session.begin():
        old = await quarantine.register(first, error_code="invalid", barriers=barriers)
        new = await quarantine.register(second, error_code="invalid", barriers=barriers)
        assert old.id != new.id

    for record in (
        replace(first, topic_id=second.topic_id),
        replace(second, topic_id=first.topic_id),
    ):
        with pytest.raises(QuarantineConflictException):
            async with session.begin():
                await quarantine.register(
                    record, error_code="invalid", barriers=barriers
                )
