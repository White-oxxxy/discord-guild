from dataclasses import replace
from pathlib import Path
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.domain.event_store.base import MEMBER_HISTORY
from src.infra.adapters.event_bus import EventBusAdapter
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxPayloadTooLargeException,
)
from src.infra.adapters.inbox_outbox.message import (
    DeferralOutcome,
    InboxSubscription,
    MessageStatus,
)
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.db.models.directory import DirectoryObservationModel
from src.infra.db.models.event_store import DomainEventModel, EventSequenceEntryModel
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.member_role import ActiveMemberRoleModel
from src.infra.db.models.outbox import OutboxCounterModel, OutboxMessageModel
from tests.factories.observations import role_update
from tests.fixtures.inbox_outbox import process_after_rollback
from tests.ioc.database import engine_provider


@pytest.fixture
async def pending_deletion(
    queue_request: AsyncContainer,
    config_path: Path,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> GuildRoleObservedIntegrationEvent:
    with config_path.open("a") as config:
        config.write("""
[outbox.write]
enabled = true
max_rows = 1
max_payload_bytes = 1048576
""")

    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    processor = await queue_request.get(InboxProcessor)
    member = replace(member_observed, discord_profile=None)
    deletion = replace(
        role_update(role_observed), action="delete", name=None, position=None
    )

    async with session.begin():
        await inbox.add(member, subscription=InboxSubscription.COMMAND)

    assert await processor.process_next() == MessageStatus.PROCESSED

    async with session.begin():
        await inbox.add(deletion, subscription=InboxSubscription.COMMAND)

    return deletion


async def assert_deletion_state(
    session: AsyncSession,
    deletion: GuildRoleObservedIntegrationEvent,
    status: MessageStatus,
) -> None:
    applied = status == MessageStatus.PROCESSED
    delivery = await session.scalar(
        select(InboxDeliveryModel.status).where(
            InboxDeliveryModel.event_id == deletion.event_id,
            InboxDeliveryModel.subscription == InboxSubscription.COMMAND,
        )
    )
    assert delivery == status

    assignment = await session.scalar(
        select(ActiveMemberRoleModel.aggregate_id).where(
            ActiveMemberRoleModel.role_id == deletion.role_id,
            ActiveMemberRoleModel.guild_id == deletion.guild_id,
        )
    )
    assert (assignment is None) == applied

    observation = await session.scalar(
        select(DirectoryObservationModel.command_applied).where(
            DirectoryObservationModel.event_id == deletion.event_id
        )
    )
    assert observation is (True if applied else None)

    facts = await session.scalars(
        select(DomainEventModel.event_id).where(
            DomainEventModel.observation_id == deletion.observation_id
        )
    )
    assert len(facts.all()) == (2 if applied else 0)

    history = await session.execute(
        select(EventSequenceEntryModel.position, EventSequenceEntryModel.id)
        .where(EventSequenceEntryModel.sequence_name == MEMBER_HISTORY)
        .order_by(EventSequenceEntryModel.position)
    )
    revisions = dict(history.all())
    assert list(revisions) == ([1, 2, 3, 4] if applied else [1, 2, 3])

    messages = set(await session.scalars(select(OutboxMessageModel.event_id)))
    assert set(revisions.values()) <= messages
    assert len(messages) == (7 if applied else 4)

    counters = await session.scalars(
        select(OutboxCounterModel.last_position).order_by(
            OutboxCounterModel.last_position
        )
    )
    assert counters.all() == ([1, 6] if applied else [4])


async def test_serialization_conflict_after_role_completion(
    queue_request: AsyncContainer,
    pending_deletion: GuildRoleObservedIntegrationEvent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = await queue_request.get(AsyncSession)
    processor = await queue_request.get(InboxProcessor)
    inbox = await queue_request.get(Inbox)
    mark = inbox.mark_as_processed
    attempts = 0

    async def conflict_once(event_id: UUID, *, subscription: InboxSubscription) -> None:
        nonlocal attempts
        assert event_id == pending_deletion.event_id
        await mark(event_id, subscription=subscription)
        await assert_deletion_state(session, pending_deletion, MessageStatus.PROCESSED)
        attempts += 1

        if attempts == 1:
            try:
                await session.execute(
                    text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
                )
            except DBAPIError as error:
                assert getattr(error.orig, "sqlstate", None) == "40001"
                raise

    monkeypatch.setattr(inbox, "mark_as_processed", conflict_once)

    assert await processor.process_next() == MessageStatus.PROCESSED
    assert attempts == 2

    async with session.begin():
        await assert_deletion_state(session, pending_deletion, MessageStatus.PROCESSED)


async def test_rejection_rolls_back_role_savepoint(
    queue_request: AsyncContainer,
    pending_deletion: GuildRoleObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    processor = await queue_request.get(InboxProcessor)
    handler = await queue_request.get(DirectoryObservationHandler)

    async def reject(event: BaseIntegrationEvent) -> None:
        assert session.in_nested_transaction()
        await handler.handle(event)
        counters = await session.scalars(select(OutboxCounterModel.last_position))
        assert sorted(counters) == [1, 6]

        raise InboxMessageRejectedException(event_id=event.event_id)

    assert (
        await replace(processor, _handle=reject).process_next() == MessageStatus.FAILED
    )

    async with session.begin():
        await assert_deletion_state(session, pending_deletion, MessageStatus.FAILED)


@pytest.mark.parametrize("buffered", [False, True], ids=["direct", "buffered"])
async def test_payload_limit_rolls_back_role_until_corrected(
    buffered: bool,
    queue_request: AsyncContainer,
    pending_deletion: GuildRoleObservedIntegrationEvent,
    migration_engine: AsyncEngine,
    caplog: pytest.LogCaptureFixture,
    config_path: Path,
) -> None:
    config_path.write_text(
        config_path.read_text().replace(
            "max_payload_bytes = 1048576", "max_payload_bytes = 1"
        )
    )

    async with (
        create_container(engine_provider(migration_engine)) as app,
        app() as request,
    ):
        limited = await request.get(InboxProcessor)
        if buffered:
            limited.selector.processed = (
                limited.selector.buffer.settings.max_consecutive_claims
            )

        result = await limited.process_with_recovery(delay_ms=1)
        assert result in (DeferralOutcome.SAVED, DeferralOutcome.SKIPPED)

    failures = {
        record.name: record.exc_info[1] for record in caplog.records if record.exc_info
    }
    failure = failures[EventBusAdapter.__module__]
    assert isinstance(failure, OutboxPayloadTooLargeException)
    assert failure.limit == 1
    assert failures[InboxProcessor.__module__] is failure

    session = await queue_request.get(AsyncSession)

    async with session.begin():
        await assert_deletion_state(session, pending_deletion, MessageStatus.PENDING)
        delivery = await session.scalar(
            select(InboxDeliveryModel).where(
                InboxDeliveryModel.event_id == pending_deletion.event_id
            )
        )
        assert delivery is not None

        if result == DeferralOutcome.SAVED:
            assert delivery.failure_count == 1
            assert delivery.last_error_code == OutboxPayloadTooLargeException.__name__
            assert delivery.next_attempt_at is not None

        else:
            assert delivery.failure_count == 0
            assert delivery.last_error_code is None
            assert delivery.next_attempt_at is None

    processor = await queue_request.get(InboxProcessor)
    assert await process_after_rollback(processor) == MessageStatus.PROCESSED

    async with session.begin():
        await assert_deletion_state(session, pending_deletion, MessageStatus.PROCESSED)
