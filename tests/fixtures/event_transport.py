import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import for_code
from confluent_kafka import Consumer, Message, TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from dishka import AsyncContainer
from faststream.confluent import KafkaBroker, Topic

from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.checkpoints import initialize
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord
from src.infra.adapters.message_broker.assignment import KafkaAssignment
from src.infra.adapters.message_broker.factory import KafkaBrokerFactory
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.adapters.message_broker.schema_registry import SchemaRegistryCodec
from src.infra.adapters.message_broker.subscriber import KafkaConsumer
from src.infra.adapters.message_broker.topology import KafkaRoutes
from tests.factories.kafka import ready_topic_ids, set_group_positions

_INCOMING = ("discord.collector.directory.v1", "discord.collector.coverage.v1")
_OUTGOING = tuple(
    f"discord.guilddirectory.{name}.v1"
    for name in ("channels", "roles", "profiles", "members")
)


@pytest.fixture
def kafka_assignment() -> KafkaAssignment:
    routes = Mock(spec=KafkaRoutes, cluster_id="cluster")
    return KafkaAssignment(_routes=routes, _metadata=Mock())


@pytest.fixture
def kafka_driver(kafka_assignment: KafkaAssignment) -> Mock:
    driver = Mock(spec=Consumer)
    driver.cluster_id.return_value = "cluster"
    kafka_assignment.assign(driver, [TopicPartition("directory", i) for i in (0, 1)])

    return driver


@pytest.fixture
async def kafka_subscriber(
    kafka_assignment: KafkaAssignment, kafka_driver: Mock
) -> AsyncIterator[KafkaConsumer]:
    broker = KafkaBroker(allow_auto_create_topics=False)
    KafkaBrokerFactory.configure_consumer(broker, kafka_assignment)

    with patch(
        "faststream.confluent.helpers.client.Consumer", return_value=kafka_driver
    ):
        client = broker.config.broker_config.builder(
            Topic("directory"),
            partitions=(),
            group_id="guild",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )

    assert isinstance(client, KafkaConsumer)
    try:
        yield client
    finally:
        await client.stop()


@pytest.fixture
def transport_generation() -> str:
    return ".g2"


@pytest.fixture
def transport_partitions() -> int:
    return 1


def _bindings(
    kafka: str,
    names: tuple[str, ...],
    generation: str,
    partitions: int,
) -> str:
    admin = AdminClient({"bootstrap.servers": kafka})
    cluster = admin.describe_cluster().result(timeout=10)
    identities = ready_topic_ids(
        admin, [name + generation for name in names], partitions
    )
    config = f'\n[kafka.topology]\ncluster_id = "{cluster.cluster_id}"\n'

    for name in names:
        config += f"""
[[kafka.topology.bindings]]
logical_name = "{name}"
physical_name = "{name}{generation}"
topic_id = "{identities[name + generation]}"
"""

    return config


@pytest.fixture
async def transport_group(
    kafka: str,
    transport_generation: str,
    transport_partitions: int,
    schema_registry: str,
    config_path: Path,
    queue_request: AsyncContainer,
    clear_kafka_credentials: None,
) -> str:
    group = str(uuid4())
    config_path.write_text(
        config_path.read_text()
        + f"""
[logging]
[kafka]
security_protocol = "PLAINTEXT"
bootstrap_servers = ["{kafka}"]
group_id = "{group}"
[schema_registry]
url = "{schema_registry}"
"""
    )
    admin = AIOKafkaAdminClient(bootstrap_servers=kafka)
    try:
        await admin.start()
        existing = await admin.list_topics()
        topics = [
            NewTopic(name + transport_generation, transport_partitions, 1)
            for name in (
                *_INCOMING,
                *_OUTGOING,
            )
            if name + transport_generation not in existing
        ]

        if topics:
            response = await admin.create_topics(topics)

            for result in response.to_object()["topic_errors"]:
                if code := result["error_code"]:
                    raise for_code(code)(result["topic"])

    finally:
        await admin.close()

    return group


@pytest.fixture
async def incoming_group(
    transport_group: str,
    config_path: Path,
    kafka: str,
    transport_generation: str,
    transport_partitions: int,
) -> str:
    config_path.write_text(
        config_path.read_text()
        + await asyncio.to_thread(
            _bindings, kafka, _INCOMING, transport_generation, transport_partitions
        )
    )
    return transport_group


@pytest.fixture
def positioned_incoming_group(
    kafka: str,
    incoming_group: str,
    transport_generation: str,
    transport_partitions: int,
) -> str:
    positions = [
        TopicPartition(name + transport_generation, partition, 0)
        for name in _INCOMING
        for partition in range(transport_partitions)
    ]
    set_group_positions(kafka, incoming_group, positions)

    return incoming_group


@pytest.fixture
async def initialized_incoming_group(positioned_incoming_group: str) -> str:
    await initialize(positioned_incoming_group)
    return positioned_incoming_group


@pytest.fixture
async def outgoing_group(
    transport_group: str,
    config_path: Path,
    kafka: str,
    transport_generation: str,
    transport_partitions: int,
) -> str:
    config_path.write_text(
        config_path.read_text()
        + await asyncio.to_thread(
            _bindings, kafka, _OUTGOING, transport_generation, transport_partitions
        )
    )
    return transport_group


@pytest.fixture
async def consumer_app(incoming_group: str) -> AsyncIterator[AsyncContainer]:
    async with create_container(process="consumer") as app:
        yield app


@pytest.fixture
async def assigned_generation(
    consumer_app: AsyncContainer, collector_record: KafkaRecord
) -> int:
    assignment = await consumer_app.get(KafkaAssignment)
    client = Mock(spec=Consumer)
    client.cluster_id.return_value = collector_record.cluster_id
    partition = TopicPartition(collector_record.topic, collector_record.partition)

    assignment.hold(client, [partition])

    generation = await assignment.admit(partition.topic, partition.partition)
    source = KafkaCheckpointConvertor.to_partition(collector_record)

    async with consumer_app() as request:
        store = await request.get(KafkaCheckpointStore)
        manager = await request.get(TransactionalManager)

        async with manager.transaction():
            initial = await store.initialize(source)
            owner = await store.acquire(initial)

    assignment.activate(
        generation, {(partition.topic, partition.partition): owner.ownership_epoch}
    )

    return generation


@pytest.fixture
def quarantined_member(
    member_observed: GuildMemberObservedIntegrationEvent,
) -> GuildMemberObservedIntegrationEvent:
    return replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )


@pytest.fixture
async def collector_record(
    consumer_app: AsyncContainer,
    incoming_group: str,
    quarantined_member: GuildMemberObservedIntegrationEvent,
) -> KafkaRecord:
    routes = await consumer_app.get(KafkaRoutes)
    router = await consumer_app.get(KafkaEventRouter)
    registry = await consumer_app.get(AsyncSchemaRegistryClient)
    records = await consumer_app.get(KafkaRecordCodec)

    logical, key = router.route(quarantined_member)
    topic = routes.physical(logical)
    codec = SchemaRegistryCodec(registry, auto_register=True)
    body = await codec.encode(topic, quarantined_member)
    headers: list[tuple[str, bytes | str | None]] = [
        ("event_id", str(quarantined_member.event_id).encode()),
        ("event_type", quarantined_member.event_type.encode()),
        ("source_context", b"Collector"),
        ("event_version", b"1"),
        ("trace", None),
        ("trace", b"\x00\xff"),
    ]

    return records.encode(
        Message(topic, 0, 0, key.encode(), body, headers),
        cluster_id=routes.cluster_id,
        topic_id=dict(routes.topic_ids)[topic],
        consumer_group=incoming_group,
    )
