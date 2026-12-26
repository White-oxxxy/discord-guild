import asyncio
from dataclasses import replace
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID

import pytest
from dishka import AsyncContainer
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.orm import Session

from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import (
    BarrierPageReader,
    Quarantine,
)
from src.infra.adapters.inbox_outbox.processors.barriers import (
    BarrierReconciler,
    BarrierSignal,
)
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierReleaseOutcome,
    BarrierScope,
    GuildBarrierCandidate,
    ProcessingBarrier,
    QuarantineDecision,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import WriteSession
from tests.factories.observations import member_update
from tests.factories.quarantine_record import admit_observation, kafka_record
from tests.ioc.database import engine_provider

COMMAND = InboxSubscription.COMMAND


@pytest.mark.parametrize("evidence_first", [False, True])
async def test_commit_notifies_after_outer_transaction_and_waits_for_both_deliveries(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    evidence_first: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    evidence = await queue_request.get(EvidenceInboxProcessor)
    ready = await queue_request.get(BarrierSignal)
    reconciler = await queue_request.get(BarrierReconciler)
    stop = asyncio.Event()
    event = replace(
        member_observed, stream_position=1, joined_at=member_observed.observed_at
    )

    async with session.begin():
        await inbox.add(member_update(event), subscription=COMMAND)
        await inbox.add(event, subscription=COMMAND)
        await admit_observation(quarantine, event)
        await admit_observation(quarantine, event, offset=1)

    assert not ready.is_set()
    first, second = (evidence, commands) if evidence_first else (commands, evidence)
    commits: list[bool] = []

    def committed(current: Session) -> None:
        assert not ready.is_set()
        commits.append(current.in_nested_transaction())

    sqlalchemy_event.listen(session.sync_session, "after_commit", committed)

    try:
        assert await first.process_next() is MessageStatus.PROCESSED
        assert ready.is_set()
        assert commits[-1] is False and True in commits
        ready.clear()

        assert await reconciler.process_page(cursor=None, size=16, stop=stop) is None
        async with session.begin():
            barriers = await session.scalars(select(InboxProcessingBarrierModel.id))
            assert len(barriers.all()) == 2

        assert await second.process_next() is MessageStatus.PROCESSED
        assert ready.is_set()
        ready.clear()
    finally:
        sqlalchemy_event.remove(session.sync_session, "after_commit", committed)

    cursor = await reconciler.process_page(cursor=None, size=1, stop=stop)
    assert cursor is not None
    assert await commands.process_next() is None

    assert await reconciler.process_page(cursor=cursor, size=1, stop=stop) is None
    assert await commands.process_next() is MessageStatus.PROCESSED
    assert not ready.is_set()

    async with session.begin():
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert (
            await session.scalar(select(DirectoryProgressModel.applied_position)) == 2
        )


async def test_late_event_advancing_the_prefix_releases_a_different_event(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    ready = await queue_request.get(BarrierSignal)
    reconciler = await queue_request.get(BarrierReconciler)
    stop = asyncio.Event()
    later = replace(role_observed, stream_position=2)

    async with session.begin():
        await inbox.add(later, subscription=COMMAND)
        await admit_observation(quarantine, later)

    assert await commands.process_next() is MessageStatus.PROCESSED
    assert ready.is_set()
    ready.clear()

    assert await reconciler.process_page(cursor=None, size=16, stop=stop) is None

    async with session.begin():
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is not None
        await inbox.add(
            replace(member_observed, stream_position=1), subscription=COMMAND
        )

    assert await commands.process_next() is MessageStatus.PROCESSED
    assert ready.is_set()
    assert await reconciler.process_page(cursor=None, size=16, stop=stop) is None

    async with session.begin():
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert (
            await session.scalar(select(DirectoryProgressModel.applied_position)) == 2
        )


@pytest.mark.parametrize("reject", [False, True])
async def test_rollback_and_rejection_do_not_signal(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
    reject: bool,
) -> None:
    session = await queue_request.get(WriteSession)
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)
    commands = await queue_request.get(InboxProcessor)
    ready = await queue_request.get(BarrierSignal)
    event = replace(role_observed, stream_position=1)

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)
        await admit_observation(quarantine, event)

    async def fail(item: BaseIntegrationEvent) -> None:
        await commands._handle(item)
        assert not ready.is_set()

        if reject:
            raise InboxMessageRejectedException(event_id=item.event_id)

        raise RuntimeError("interrupted")

    processor = replace(commands, _handle=fail)

    if reject:
        assert await processor.process_next() is MessageStatus.FAILED
    else:
        with pytest.raises(RuntimeError, match="interrupted"):
            await processor.process_next()

    assert not ready.is_set()

    async with session.begin():
        assert await session.scalar(select(DirectoryObservationModel.event_id)) is None
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is not None
        assert await session.scalar(select(InboxDeliveryModel.status)) == (
            MessageStatus.FAILED if reject else MessageStatus.PENDING
        )


async def test_page_skips_unbound_reasons_and_stops_at_initial_high_watermark(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
    migration_engine: AsyncEngine,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    reader = await queue_request.get(BarrierPageReader)
    role = replace(role_observed, stream_position=1)
    old = tuple(
        ProcessingBarrier(scope=BarrierScope.GUILD, guild_id=str(guild))
        for guild in range(100, 116)
    )

    assert (await reader.read_page(cursor=None, size=16)).cursor is None

    async with session.begin():
        await quarantine.register(kafka_record(), error_code="legacy", barriers=old)
        await inbox.add(role, subscription=COMMAND)
        admitted = await admit_observation(quarantine, role, offset=1)

    assert await commands.process_next() is MessageStatus.PROCESSED
    first = await reader.read_page(cursor=None, size=16)
    assert not first.candidates and first.cursor is not None

    async with session.begin():
        await quarantine.register(
            replace(kafka_record(), offset=2),
            error_code="manual",
            barriers=(ProcessingBarrier(scope=BarrierScope.STREAM),),
        )

    trace = Mock()
    sqlalchemy_event.listen(
        migration_engine.sync_engine, "before_cursor_execute", trace
    )

    try:
        last = await reader.read_page(cursor=first.cursor, size=1)
    finally:
        sqlalchemy_event.remove(
            migration_engine.sync_engine, "before_cursor_execute", trace
        )

    assert last.cursor is None
    (candidate,) = last.candidates
    assert isinstance(candidate, GuildBarrierCandidate)
    decision = candidate.decision
    assert candidate.guild_id == "11" and decision.id == admitted.id
    assert decision.version == admitted.version
    assert decision.admitted_event_id == role.event_id

    statements = [
        item.args[2]
        for item in trace.call_args_list
        if "inbox_processing_barriers" in item.args[2]
    ]
    assert len(statements) == 1
    assert "payload" not in statements[0]
    assert "headers" not in statements[0]
    assert "FOR UPDATE" not in statements[0]

    page = await reader.read_page(cursor=None, size=16)
    following = await reader.read_page(cursor=page.cursor, size=1)
    assert following.cursor is not None
    broad = await reader.read_page(cursor=following.cursor, size=1)
    assert broad.cursor is None and not broad.candidates


async def test_stale_confirmation_does_not_prevent_release_for_another_guild(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    reader = await queue_request.get(BarrierPageReader)
    reconciler = await queue_request.get(BarrierReconciler)
    role = replace(role_observed, stream_position=1)
    member = replace(member_observed, guild_id="99", stream_position=1)

    async with session.begin():
        await inbox.add(role, subscription=COMMAND)
        await inbox.add(member, subscription=COMMAND)
        first = await admit_observation(quarantine, role)
        await admit_observation(quarantine, member, offset=1)

    assert await commands.process_next() is MessageStatus.PROCESSED
    assert await commands.process_next() is MessageStatus.PROCESSED

    page = await reader.read_page(cursor=None, size=16)
    assert len(page.candidates) == 2

    async with session.begin():
        await session.execute(
            update(DirectoryObservationModel)
            .where(DirectoryObservationModel.guild_id == "11")
            .values(payload_sha256="0" * 64)
        )

    cached = AsyncMock(spec=BarrierPageReader)
    cached.read_page.return_value = page
    processor = replace(reconciler, _reader=cached)
    await processor.process_page(cursor=None, size=16, stop=asyncio.Event())

    async with session.begin():
        remaining = await session.scalars(
            select(InboxProcessingBarrierModel.quarantine_id)
        )
        assert remaining.all() == [first.id]


@pytest.mark.parametrize("sqlstate", ["40001", "40003"])
async def test_release_error_retries_only_the_release_or_waits_for_a_new_scan(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
    sqlstate: str,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    reconciler = await queue_request.get(BarrierReconciler)
    event = replace(role_observed, stream_position=1)
    stop = asyncio.Event()

    async with session.begin():
        await inbox.add(event, subscription=COMMAND)
        await admit_observation(quarantine, event)

    assert await commands.process_next() is MessageStatus.PROCESSED
    attempts = 0

    async def interrupted(
        decision: QuarantineDecision, *, guild_id: str, expected_command_id: UUID
    ) -> BarrierReleaseOutcome:
        nonlocal attempts
        attempts += 1
        result = await quarantine.release_applied(
            decision, guild_id=guild_id, expected_command_id=expected_command_id
        )

        if attempts == 1:
            await session.execute(
                text("SELECT crdb_internal.force_error(:state, 'interrupted')"),
                {"state": sqlstate},
            )

        return result

    fault = AsyncMock(spec=Quarantine)
    fault.release_applied.side_effect = interrupted
    processor = replace(reconciler, _quarantine=fault)
    assert await processor.process_page(cursor=None, size=16, stop=stop) is None

    if sqlstate == "40003":
        assert attempts == 1

        async with session.begin():
            assert (
                await session.scalar(select(InboxProcessingBarrierModel.id)) is not None
            )
            assert (
                await session.scalar(select(DirectoryProgressModel.barrier_revision))
                == 2
            )

        assert await processor.process_page(cursor=None, size=16, stop=stop) is None

    assert attempts == 2
    assert await commands.process_next() is None

    async with session.begin():
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert (
            await session.scalar(select(DirectoryProgressModel.barrier_revision)) == 3
        )
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PROCESSED
        )


@pytest.mark.parametrize("binding", ["barrier", "receipt", "legacy"])
async def test_two_replicas_recover_the_same_lost_signal_once(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    role_observed: GuildRoleObservedIntegrationEvent,
    binding: str,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    inbox = await queue_request.get(Inbox)
    commands = await queue_request.get(InboxProcessor)
    signal = await queue_request.get(BarrierSignal)
    observation = replace(role_observed, stream_position=1)
    rendezvous = asyncio.Barrier(2)
    outcomes: list[BarrierReleaseOutcome] = []
    entry = None

    async with session.begin():
        await inbox.add(observation, subscription=COMMAND)

        if binding == "barrier":
            entry = await admit_observation(quarantine, observation)

    assert await commands.process_next() is MessageStatus.PROCESSED
    assert signal.is_set() == (binding == "barrier")
    signal.clear()

    if entry is None:
        async with session.begin():
            if binding == "legacy":
                await session.execute(
                    update(DirectoryObservationModel).values(command_delivery_id=None)
                )

            entry = await admit_observation(quarantine, observation)

    async def replica() -> None:
        async with (
            create_container(engine_provider(migration_engine)) as app,
            app() as request,
        ):
            assert not (await app.get(BarrierSignal)).is_set()
            processor = await request.get(BarrierReconciler)
            target = await request.get(Quarantine)
            reader = await request.get(BarrierPageReader)
            page = await reader.read_page(cursor=None, size=16)
            assert len(page.candidates) == 1
            await rendezvous.wait()

            async def release(
                decision: QuarantineDecision,
                *,
                guild_id: str,
                expected_command_id: UUID,
            ) -> BarrierReleaseOutcome:
                result = await target.release_applied(
                    decision, guild_id=guild_id, expected_command_id=expected_command_id
                )
                outcomes.append(result)
                return result

            cached = AsyncMock(spec=BarrierPageReader)
            cached.read_page.return_value = page
            observed = AsyncMock(spec=Quarantine)
            observed.release_applied.side_effect = release
            reconciler = replace(processor, _reader=cached, _quarantine=observed)
            await reconciler.process_page(cursor=None, size=16, stop=asyncio.Event())

    async with asyncio.timeout(15):
        await asyncio.gather(replica(), replica())

    assert set(outcomes) == {
        BarrierReleaseOutcome.ABSENT,
        BarrierReleaseOutcome.RELEASED,
    }

    async with session.begin():
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert (
            await session.scalar(select(DirectoryProgressModel.barrier_revision)) == 3
        )
        assert await quarantine.get(entry.id) == entry


async def test_ordinary_command_only_runs_the_existing_barrier_checks(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    commands = await queue_request.get(InboxProcessor)
    ready = await queue_request.get(BarrierSignal)
    inbox = await queue_request.get(Inbox)

    async with session.begin():
        await inbox.add(replace(role_observed, stream_position=1), subscription=COMMAND)

    trace = Mock()
    sqlalchemy_event.listen(
        migration_engine.sync_engine, "before_cursor_execute", trace
    )

    try:
        assert await commands.process_next() is MessageStatus.PROCESSED
    finally:
        sqlalchemy_event.remove(
            migration_engine.sync_engine, "before_cursor_execute", trace
        )

    checks = [
        item.args[2]
        for item in trace.call_args_list
        if "inbox_processing_barriers" in item.args[2]
    ]

    assert len(checks) == 2
    assert "EXISTS" in checks[0]
    assert "admitted_event_id" in checks[1]
    assert not ready.is_set()


async def test_retried_command_signals_only_after_successful_attempt(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    commands = await queue_request.get(InboxProcessor)
    ready = await queue_request.get(BarrierSignal)
    inbox = await queue_request.get(Inbox)
    quarantine = await queue_request.get(Quarantine)
    observation = replace(role_observed, stream_position=1)

    async with session.begin():
        await inbox.add(observation, subscription=COMMAND)
        await admit_observation(quarantine, observation)

    mark = inbox.mark_as_processed
    attempts = 0

    async def finish(event_id: UUID, *, subscription: InboxSubscription) -> None:
        nonlocal attempts
        assert not ready.is_set()
        await mark(event_id, subscription=subscription)
        attempts += 1

        if attempts == 1:
            await session.execute(
                text("SELECT crdb_internal.force_error('40001', 'retry')")
            )

    with (
        patch.object(inbox, "mark_as_processed", side_effect=finish),
        patch.object(ready, "set", wraps=ready.set) as notify,
    ):
        assert await commands.process_next() is MessageStatus.PROCESSED
        notify.assert_called_once_with()

    assert attempts == 2
    assert ready.is_set()

    async with session.begin():
        assert (
            await session.scalar(select(DirectoryProgressModel.barrier_revision)) == 2
        )
