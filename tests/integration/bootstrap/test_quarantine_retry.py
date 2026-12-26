import asyncio
import sys
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest
from aiokafka import AIOKafkaConsumer, TopicPartition
from confluent_kafka.schema_registry import AsyncSchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError
from dishka import AsyncContainer
from sqlalchemy import select

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.quarantine import QuarantineProcessor
from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord, QuarantineStatus
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import WriteSession
from tests.factories.observations import member_update
from tests.factories.quarantine_record import register_due
from tests.fixtures.kafka import configure_processes


@pytest.mark.migrated_queue
@pytest.mark.parametrize("transport_generation", [".g3"])
async def test_consumer_and_commands_restore_quarantined_member(
    kafka: str,
    incoming_group: str,
    collector_record: KafkaRecord,
    quarantined_member: GuildMemberObservedIntegrationEvent,
    queue_request: AsyncContainer,
    config_path: Path,
    signal_settings: TaskiqKafkaSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path.write_text(config_path.read_text().replace("[logging]\n", ""))
    configure_processes(config_path, signal_settings, monkeypatch, 5)

    with config_path.open("a") as config:
        config.write("""
[sender]
interval_ms = 10
shutdown_timeout_seconds = 2

[inbox.barriers]
interval_seconds = 1
min_interval_ms = 50

[kafka.quarantine]
poll_interval_seconds = 1
initial_delay_seconds = 1
""")

    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    following = member_update(quarantined_member)

    async with session.begin():
        entry = await register_due(quarantine, collector_record)
        await inbox.add(following, subscription=InboxSubscription.COMMAND)

    async with create_container(process="consumer") as app, app() as request:
        processor = await request.get(QuarantineProcessor)

        with patch.object(
            AsyncSchemaRegistryClient,
            "get_schema",
            side_effect=SchemaRegistryError(404, 40403, "Schema not found"),
        ) as missing:
            await processor.process(entry)
            missing.assert_awaited_once()

    async with session.begin():
        waiting = await quarantine.get(entry.id)
        assert waiting is not None
        assert waiting.status is QuarantineStatus.WAITING
        assert waiting.version == waiting.attempts == 1
        assert waiting.record == collector_record
        assert (await session.scalars(select(InboxDeliveryModel.event_id))).all() == [
            following.event_id
        ]

    partition = TopicPartition(collector_record.topic, collector_record.partition)
    offsets = AIOKafkaConsumer(bootstrap_servers=kafka, group_id=incoming_group)
    processes: list[asyncio.subprocess.Process] = []

    async with offsets:
        assert await offsets.committed(partition) is None
        assert (await offsets.end_offsets([partition]))[partition] == 0

        try:
            for args in (
                ("src.bootstrap.commands",),
                ("src.bootstrap.transport", "consumer"),
            ):
                processes.append(
                    await asyncio.create_subprocess_exec(sys.executable, "-m", *args)
                )

            async with asyncio.timeout(25):
                while True:
                    assert all(process.returncode is None for process in processes)

                    async with session.begin():
                        position = await session.scalar(
                            select(DirectoryProgressModel.applied_position)
                        )

                    if position == following.stream_position:
                        break

                    await asyncio.sleep(0.05)

        finally:
            for process in processes:
                if process.returncode is None:
                    process.terminate()

            async with asyncio.timeout(15):
                codes = await asyncio.gather(*(process.wait() for process in processes))

        assert codes == [0, 0]
        assert await offsets.committed(partition) is None
        assert (await offsets.end_offsets([partition]))[partition] == 0

    async with session.begin():
        assert await quarantine.get(entry.id) == replace(
            entry,
            status=QuarantineStatus.ADMITTED,
            admitted_event_id=quarantined_member.event_id,
            next_attempt_at=None,
            attempts=2,
            version=2,
        )
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None

        deliveries = (await session.scalars(select(InboxDeliveryModel))).all()
        assert len(deliveries) == 3
        assert all(item.status == MessageStatus.PROCESSED for item in deliveries)
        assert {(item.event_id, item.subscription) for item in deliveries} == {
            (quarantined_member.event_id, InboxSubscription.COMMAND),
            (quarantined_member.event_id, InboxSubscription.EVIDENCE),
            (following.event_id, InboxSubscription.COMMAND),
        }
