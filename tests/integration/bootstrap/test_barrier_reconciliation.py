import asyncio
import sys
from dataclasses import replace
from pathlib import Path
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings
from src.infra.db.models.directory import DirectoryProgressModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from tests.factories.observations import member_update, role_update
from tests.factories.quarantine_record import admit_observation
from tests.fixtures.kafka import configure_processes


async def _wait_for_commit(
    process: asyncio.subprocess.Process,
    session: AsyncSession,
    *,
    event_id: UUID,
    quarantine_id: UUID,
    blocked: bool,
) -> None:
    async with asyncio.timeout(15):
        while True:
            assert process.returncode is None

            async with session.begin():
                statuses = (
                    await session.scalars(
                        select(InboxDeliveryModel.status).where(
                            InboxDeliveryModel.event_id == event_id
                        )
                    )
                ).all()
                active = await session.scalar(
                    select(InboxProcessingBarrierModel.id).where(
                        InboxProcessingBarrierModel.quarantine_id == quarantine_id
                    )
                )

            assert MessageStatus.FAILED not in statuses
            assert len(statuses) == (2 if blocked else 1)

            if (active is not None) == blocked and all(
                status == MessageStatus.PROCESSED for status in statuses
            ):
                return

            await asyncio.sleep(0.05)


async def test_commands_recovers_after_lost_signal_and_resumes_live_releases(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
    config_path: Path,
    signal_settings: TaskiqKafkaSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configure_processes(config_path, signal_settings, monkeypatch, 5)
    with config_path.open("a") as config:
        config.write("""
[sender]
interval_ms = 10
shutdown_timeout_seconds = 2

[inbox.barriers]
interval_seconds = 60
min_interval_ms = 60000
page_size = 1
""")

    session = await queue_request.get(AsyncSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    command = (sys.executable, "-m", "src.bootstrap.commands")
    role = replace(role_observed, stream_position=1)
    member = replace(
        member_observed,
        guild_id="99",
        stream_position=1,
        joined_at=member_observed.observed_at,
    )
    following = member_update(member)

    async with session.begin():
        await inbox.add(role, subscription=InboxSubscription.COMMAND)
        initial = await admit_observation(quarantine, role)

    assert await processor.process_next() is MessageStatus.PROCESSED
    first = await asyncio.create_subprocess_exec(*command)

    try:
        await _wait_for_commit(
            first,
            session,
            event_id=role.event_id,
            quarantine_id=initial.id,
            blocked=False,
        )

        async with session.begin():
            await inbox.add(member, subscription=InboxSubscription.COMMAND)
            await inbox.add(following, subscription=InboxSubscription.COMMAND)
            interrupted = await admit_observation(quarantine, member, offset=1)

        await _wait_for_commit(
            first,
            session,
            event_id=member.event_id,
            quarantine_id=interrupted.id,
            blocked=True,
        )
    finally:
        if first.returncode is None:
            first.kill()

        await asyncio.wait_for(first.wait(), 10)

    async with session.begin():
        assert (
            await session.scalar(
                select(InboxDeliveryModel.status).where(
                    InboxDeliveryModel.event_id == following.event_id
                )
            )
            == MessageStatus.PENDING
        )

    config_path.write_text(
        config_path.read_text().replace(
            "min_interval_ms = 60000", "min_interval_ms = 50"
        )
    )
    second = await asyncio.create_subprocess_exec(*command)

    try:
        await _wait_for_commit(
            second,
            session,
            event_id=following.event_id,
            quarantine_id=interrupted.id,
            blocked=False,
        )

        changed = role_update(role)
        last = role_update(changed)

        async with session.begin():
            await inbox.add(changed, subscription=InboxSubscription.COMMAND)
            await inbox.add(last, subscription=InboxSubscription.COMMAND)
            live = await admit_observation(quarantine, changed, offset=2)

        await _wait_for_commit(
            second,
            session,
            event_id=last.event_id,
            quarantine_id=live.id,
            blocked=False,
        )

    finally:
        if second.returncode is None:
            second.terminate()

        try:
            await asyncio.wait_for(second.wait(), 10)
        except TimeoutError:
            second.kill()
            await second.wait()
            raise

    assert second.returncode == 0

    async with session.begin():
        positions = await session.execute(
            select(
                DirectoryProgressModel.guild_id, DirectoryProgressModel.applied_position
            )
        )
        assert set(positions) == {("11", 3), ("99", 2)}
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert await quarantine.get(interrupted.id) == interrupted
