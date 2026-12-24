import logging
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from structlog.contextvars import get_contextvars

from src.application.command.role.snapshots import RoleSnapshotFactory
from src.application.event.member import DiscordProfileSnapshot
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.event.role import GuildRoleDeletedDomainEvent
from src.domain.factories.role import GuildRoleEventFactory
from src.domain.values.guild_role.base import RoleDetails, RoleKey
from src.domain.values.profile.base import DiscordProfile
from src.infra.adapters.event_bus import EventBusAdapter
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxBatchIntegrityException,
    OutboxMessageAlreadyExistException,
)
from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext
from src.infra.adapters.message_broker.integration_events.discord_profile import (
    DiscordProfileSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_history import (
    GuildMemberRoleRecordedIntegrationEvent,
    GuildMembershipRecordedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_role import (
    GuildRoleDeletedIntegrationEvent,
    GuildRoleSnapshotIntegrationEvent,
)
from tests.factories.history import role_observation
from tests.factories.member_history import make_membership_revision, make_role_revision


@pytest.mark.parametrize("failed", [False, True])
async def test_publish_logs_outbox_result(
    failed: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    event = DiscordProfileSnapshot(
        aggregate_id=uuid4(),
        aggregate_version=1,
        user_id="22",
        valid_from=datetime.now(UTC),
        profile=DiscordProfile(username="private"),
    )
    outbox = AsyncMock(spec=Outbox)
    bus = EventBusAdapter(outbox, DirectoryEventConvertor())
    error = OutboxMessageAlreadyExistException(event_id=uuid4())

    async def add(event: DiscordProfileSnapshotIntegrationEvent) -> None:
        context = get_contextvars()
        assert context["operation"] == "event_bus.publish"
        assert context["event_id"] == event.event_id
        assert context["aggregate_id"] == event.aggregate_id

        if failed:
            raise error

    outbox.add.side_effect = add

    with (
        LogContext(operation="outer"),
        caplog.at_level(logging.DEBUG, logger=EventBusAdapter.__module__),
    ):
        if failed:
            with pytest.raises(OutboxMessageAlreadyExistException) as raised:
                await bus.publish(event)

            assert raised.value is error
        else:
            await bus.publish(event)

        assert get_contextvars() == {"operation": "outer"}

    outbox.add.assert_awaited_once()
    (record,) = caplog.records
    assert record.name == EventBusAdapter.__module__
    assert record.__dict__["log_type"] == LogType.DEV
    assert (
        record.__dict__["event_name"] == DiscordProfileSnapshotIntegrationEvent.__name__
    )

    if failed:
        assert record.levelno == logging.ERROR
        assert record.__dict__["error_type"] == type(error).__name__
        assert record.exc_info is not None
        assert record.exc_info[1] is error
    else:
        assert record.levelno == logging.DEBUG
        assert record.exc_info is None


async def test_role_outbox_contract(
    role: GuildRoleAggregate,
    role_key: RoleKey,
    outgoing: OutboxEventMapper,
) -> None:
    outbox = AsyncMock(spec=Outbox)
    bus = EventBusAdapter(outbox, DirectoryEventConvertor())
    first = role_observation(role_key, 1)
    details = RoleDetails(name="Mods", position=0, color=42, permissions=2**65)
    role.observe(GuildRoleEventFactory.from_observation(role, first, details))

    await bus.publish(RoleSnapshotFactory.from_role(role))
    snapshot = outbox.add.await_args_list[0].kwargs["event"]

    assert isinstance(snapshot, GuildRoleSnapshotIntegrationEvent)
    assert snapshot.aggregate_id == str(role.id.value)
    assert snapshot.aggregate_version == 1
    assert "Mods" not in repr(snapshot)

    message = outgoing.to_message(snapshot)
    assert message.payload == {
        "guild_id": "11",
        "role_id": "33",
        "name": "Mods",
        "position": 0,
        "valid_from": first.observed_at.isoformat(),
    }
    assert outgoing.to_event(message) == snapshot

    last = role_observation(role_key, 3)
    occurred_at = last.observed_at - timedelta(seconds=1)
    deletion = GuildRoleDeletedDomainEvent(
        aggregate_id=role.id,
        observation=replace(last, occurred_at=occurred_at),
    )
    role.observe(deletion)

    await bus.publish(deletion)
    deleted = outbox.add.await_args_list[1].kwargs["event"]

    assert isinstance(deleted, GuildRoleDeletedIntegrationEvent)
    assert deleted.aggregate_id == snapshot.aggregate_id
    assert deleted.aggregate_version == 2
    assert deleted.event_id == deletion.id
    assert deleted.accurate_at == deletion.created_at
    assert deleted.valid_from == occurred_at

    message = outgoing.to_message(deleted)
    assert message.payload == {
        "guild_id": "11",
        "role_id": "33",
        "valid_from": occurred_at.isoformat(),
    }
    assert outgoing.to_event(message) == deleted


async def test_history_outbox_preserves_publication_metadata(
    outgoing: OutboxEventMapper,
) -> None:
    outbox = AsyncMock(spec=Outbox)
    bus = EventBusAdapter(outbox, DirectoryEventConvertor())
    member = make_membership_revision()
    role = replace(
        make_role_revision(member),
        revision=2,
        stream_position=2**64 - 1,
        supporting_observation_ids=(uuid4(), uuid4()),
        correction_reason="local evidence",
        retracted=True,
    )

    for revision in (member, role):
        await bus.publish(revision)
        event = outbox.add.await_args_list[-1].kwargs["event"]

        assert isinstance(
            event,
            (
                GuildMembershipRecordedIntegrationEvent,
                GuildMemberRoleRecordedIntegrationEvent,
            ),
        )
        assert event.event_id == revision.event_id
        assert event.event_type == revision.event_type
        assert event.aggregate_id == str(revision.aggregate_id)
        assert event.accurate_at == revision.recorded_at
        assert event.source == revision.source.value
        assert event.delivery == revision.delivery.value
        assert event.stream_position == revision.stream_position
        assert event.supporting_observation_ids == revision.supporting_observation_ids
        assert event.retracted == revision.retracted

        message = outgoing.to_message(event)
        assert "correction_reason" not in message.payload
        assert outgoing.to_event(message) == event


@pytest.mark.parametrize("failed", [False, True])
async def test_batch_publication_logs_once(
    failed: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    outbox = AsyncMock(spec=Outbox)
    bus = EventBusAdapter(outbox, DirectoryEventConvertor())
    member = make_membership_revision()
    events = (member, make_role_revision(member))
    error = OutboxBatchIntegrityException()

    async def add_many(items: tuple[object, ...]) -> None:
        assert len(items) == 2
        assert get_contextvars() == {"operation": "event_bus.publish", "event_count": 2}
        if failed:
            raise error

    outbox.add_many.side_effect = add_many

    with (
        LogContext(operation="outer"),
        caplog.at_level(logging.DEBUG, logger=EventBusAdapter.__module__),
    ):
        await bus.publish(())
        if failed:
            with pytest.raises(OutboxBatchIntegrityException) as raised:
                await bus.publish(events)
            assert raised.value is error
        else:
            await bus.publish(events)

        assert get_contextvars() == {"operation": "outer"}

    outbox.add.assert_not_awaited()
    outbox.add_many.assert_awaited_once()
    (record,) = caplog.records
    assert record.__dict__["event_count"] == 2
    assert record.levelno == (logging.ERROR if failed else logging.DEBUG)
    if failed:
        assert record.__dict__["error_type"] == type(error).__name__
