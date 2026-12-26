import asyncio
from dataclasses import replace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import delete, select, update
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy.ext.asyncio import AsyncEngine

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import (
    BarrierPageReader,
    CoverageBarrierRelease,
    Quarantine,
)
from src.infra.adapters.inbox_outbox.processors.barriers import BarrierReconciler
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierReleaseOutcome,
    BarrierScope,
    CoverageBarrierCandidate,
    ProcessingBarrier,
    QuarantineEntry,
    QuarantineStatus,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.outbox import OutboxMessageModel
from src.infra.db.models.quarantine import InboxProcessingBarrierModel
from src.infra.db.session import WriteSession
from tests.factories.quarantine_record import kafka_record
from tests.ioc.database import engine_provider


async def _apply(
    request: AsyncContainer,
    event: CollectionCoverageChangedIntegrationEvent,
) -> None:
    session = await request.get(WriteSession)
    inbox = await request.get(Inbox)
    processor = await request.get(InboxProcessor)

    async with session.begin():
        await inbox.add(event, subscription=InboxSubscription.COMMAND)

    assert await processor.process_next() is MessageStatus.PROCESSED


async def _admit_duplicate(
    request: AsyncContainer,
    event: CollectionCoverageChangedIntegrationEvent,
    *,
    offset: int = 0,
) -> QuarantineEntry:
    session = await request.get(WriteSession)
    quarantine = await request.get(Quarantine)
    pending = ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True)

    async with session.begin():
        entry = await quarantine.register(
            replace(kafka_record(), offset=offset),
            error_code="schema",
            barriers=(pending,),
        )
        await quarantine.admit(entry, event=event)
        admitted = await quarantine.get(entry.id)
        assert admitted is not None
        assert admitted.status is QuarantineStatus.ADMITTED

        return admitted


async def _candidate(request: AsyncContainer) -> CoverageBarrierCandidate:
    reader = await request.get(BarrierPageReader)
    page = await reader.read_page(cursor=None, size=1)
    (candidate,) = page.candidates
    assert isinstance(candidate, CoverageBarrierCandidate)

    return candidate


async def test_reconciles_an_already_applied_checkpoint_after_newer_versions(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    positions = await queue_request.get(DirectoryPositionReader)
    processor = await queue_request.get(InboxProcessor)
    reconciler = await queue_request.get(BarrierReconciler)
    successor = replace(
        coverage_changed, aggregate_version=2, event_id=uuid4(), gap=None
    )

    await _apply(queue_request, coverage_changed)
    await _apply(queue_request, successor)
    entry = await _admit_duplicate(queue_request, coverage_changed)
    assert await processor.process_next() is None

    history = select(DomainEventModel.event_id).order_by(
        DomainEventModel.aggregate_version
    )
    deliveries = select(InboxDeliveryModel.id).order_by(InboxDeliveryModel.id)
    outgoing = select(OutboxMessageModel.event_id).order_by(OutboxMessageModel.event_id)

    async with session.begin():
        assert await positions.confirmed_position(coverage_changed.guild_id) is None
        assert (
            await session.scalar(select(InboxProcessingBarrierModel.quarantine_id))
            == entry.id
        )
        events = (await session.scalars(history)).all()
        commands = (await session.scalars(deliveries)).all()
        messages = (await session.scalars(outgoing)).all()
        assert len(events) == len(commands) == 2

    for _ in range(2):
        assert (
            await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())
            is None
        )

    async with session.begin():
        assert await positions.confirmed_position(coverage_changed.guild_id) == 0
        assert await session.scalar(select(InboxProcessingBarrierModel.id)) is None
        assert (await session.scalars(history)).all() == events
        assert (await session.scalars(deliveries)).all() == commands
        assert (await session.scalars(outgoing)).all() == messages


@pytest.mark.parametrize("change", ["guild", "family", "version", "position", "gap"])
async def test_changed_coverage_cannot_confirm_the_original_observation(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    change: str,
) -> None:
    session = await queue_request.get(WriteSession)
    mapper = await queue_request.get(InboxEventMapper)
    release = await queue_request.get(CoverageBarrierRelease)

    await _apply(queue_request, coverage_changed)
    entry = await _admit_duplicate(queue_request, coverage_changed)
    candidate = await _candidate(queue_request)
    changed = {
        "guild": replace(coverage_changed, guild_id="99"),
        "family": replace(coverage_changed, activity_family="roles"),
        "version": replace(coverage_changed, aggregate_version=2),
        "position": replace(coverage_changed, stream_position=1),
        "gap": replace(coverage_changed, gap=None),
    }[change]
    message = mapper.to_message(changed, subscription=InboxSubscription.COMMAND)

    async with session.begin():
        await session.execute(
            update(InboxMessageModel).values(
                payload=message.payload, aggregate_version=message.aggregate_version
            )
        )

        assert await release.release(candidate) is BarrierReleaseOutcome.UNCONFIRMED
        assert (
            await session.scalar(select(InboxProcessingBarrierModel.quarantine_id))
            == entry.id
        )


@pytest.mark.parametrize(
    "change", ["observation", "stream", "status", "command", "explicit"]
)
async def test_rechecks_evidence_in_the_release_transaction(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    change: str,
) -> None:
    session = await queue_request.get(WriteSession)
    release = await queue_request.get(CoverageBarrierRelease)

    await _apply(queue_request, coverage_changed)
    entry = await _admit_duplicate(queue_request, coverage_changed)
    candidate = await _candidate(queue_request)

    async with session.begin():
        match change:
            case "observation":
                await session.execute(
                    update(DomainEventModel).values(observation_id=uuid4())
                )
            case "stream":
                await session.execute(
                    update(AggregateStreamModel).values(
                        stream_key='["99","membership"]'
                    )
                )
            case "status":
                await session.execute(
                    update(InboxDeliveryModel).values(status=MessageStatus.FAILED)
                )
            case "command":
                await session.execute(update(InboxDeliveryModel).values(id=uuid4()))
            case "explicit":
                await session.execute(
                    update(InboxProcessingBarrierModel).values(awaiting_route=False)
                )

    async with session.begin():
        outcome = await release.release(candidate)
        expected = (
            BarrierReleaseOutcome.ABSENT
            if change == "explicit"
            else BarrierReleaseOutcome.UNCONFIRMED
        )
        assert outcome is expected
        assert (
            await session.scalar(select(InboxProcessingBarrierModel.quarantine_id))
            == entry.id
        )


async def test_noop_without_an_event_store_observation_cannot_release_another_hold(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    reconciler = await queue_request.get(BarrierReconciler)
    duplicate = replace(coverage_changed, event_id=uuid4())

    await _apply(queue_request, coverage_changed)
    await _apply(queue_request, duplicate)
    unresolved = await _admit_duplicate(queue_request, duplicate)
    await _admit_duplicate(queue_request, coverage_changed, offset=1)

    async with session.begin():
        observations = await session.scalars(select(DomainEventModel.observation_id))
        assert observations.all() == [coverage_changed.event_id]

    await reconciler.process_page(cursor=None, size=2, stop=asyncio.Event())

    async with session.begin():
        holds = await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        assert holds.all() == [unresolved.id]


async def test_reconciles_one_reason_at_a_time_after_rollback(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    release = await queue_request.get(CoverageBarrierRelease)
    positions = await queue_request.get(DirectoryPositionReader)
    quarantine = await queue_request.get(Quarantine)

    await _apply(queue_request, coverage_changed)
    first = await _admit_duplicate(queue_request, coverage_changed)
    second = await _admit_duplicate(queue_request, coverage_changed, offset=1)
    candidate = await _candidate(queue_request)

    async with session.begin() as transaction:
        stale = replace(candidate.decision, version=candidate.decision.version + 1)

        with pytest.raises(StaleQuarantineEntryException):
            await release.release(replace(candidate, decision=stale))

        assert await release.release(candidate) is BarrierReleaseOutcome.RELEASED
        assert await positions.confirmed_position(coverage_changed.guild_id) is None

        await transaction.rollback()

    async with session.begin():
        holds = await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        assert set(holds) == {first.id, second.id}
        assert await release.release(candidate) is BarrierReleaseOutcome.RELEASED
        assert await release.release(candidate) is BarrierReleaseOutcome.ABSENT
        assert await positions.confirmed_position(coverage_changed.guild_id) is None

    remaining = await _candidate(queue_request)
    assert remaining.decision.id != candidate.decision.id

    async with session.begin():
        assert await release.release(remaining) is BarrierReleaseOutcome.RELEASED
        assert await positions.confirmed_position(coverage_changed.guild_id) == 0
        assert await quarantine.get(first.id) == first
        assert await quarantine.get(second.id) == second


async def test_recreated_command_cannot_stand_in_for_the_original_delivery(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    session = await queue_request.get(WriteSession)
    reconciler = await queue_request.get(BarrierReconciler)

    await _apply(queue_request, coverage_changed)

    async with session.begin():
        original = (await session.scalars(select(InboxDeliveryModel.id))).one()
        await session.execute(delete(InboxDeliveryModel))

    await _apply(queue_request, coverage_changed)
    entry = await _admit_duplicate(queue_request, coverage_changed)

    async with session.begin():
        command = (await session.scalars(select(InboxDeliveryModel))).one()
        assert command.id != original
        assert command.status is MessageStatus.PROCESSED
        recorded_at = (
            await session.scalars(select(DomainEventModel.recorded_at))
        ).one()
        assert command.processed_at is not None
        assert recorded_at != command.processed_at

    await reconciler.process_page(cursor=None, size=1, stop=asyncio.Event())

    async with session.begin():
        holds = await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        assert holds.all() == [entry.id]


async def test_two_replicas_confirm_the_same_checkpoint_only_once(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    migration_engine: AsyncEngine,
) -> None:
    await _apply(queue_request, coverage_changed)
    await _admit_duplicate(queue_request, coverage_changed)
    rendezvous = asyncio.Barrier(2)

    async def replica() -> BarrierReleaseOutcome:
        async with (
            create_container(engine_provider(migration_engine)) as app,
            app() as request,
        ):
            release = await request.get(CoverageBarrierRelease)
            retry = await request.get(TransactionRetry)
            manager = await request.get(TransactionalManager)
            candidate = await _candidate(request)
            await rendezvous.wait()

            async def confirm() -> BarrierReleaseOutcome:
                async with manager.transaction():
                    return await release.release(candidate)

            return await retry.run(confirm)

    async with asyncio.timeout(15):
        outcomes = await asyncio.gather(replica(), replica())

    assert set(outcomes) == {
        BarrierReleaseOutcome.RELEASED,
        BarrierReleaseOutcome.ABSENT,
    }


async def test_page_excludes_explicit_holds_and_never_loads_payloads(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    migration_engine: AsyncEngine,
) -> None:
    session = await queue_request.get(WriteSession)
    quarantine = await queue_request.get(Quarantine)
    reader = await queue_request.get(BarrierPageReader)
    reconciler = await queue_request.get(BarrierReconciler)

    await _apply(queue_request, coverage_changed)

    async with session.begin():
        explicit = await quarantine.register(
            kafka_record(),
            error_code="manual",
            barriers=(
                ProcessingBarrier(scope=BarrierScope.PARTITION),
                ProcessingBarrier(scope=BarrierScope.STREAM),
                ProcessingBarrier(scope=BarrierScope.GUILD, guild_id="11"),
            ),
        )
        await quarantine.admit(explicit, event=coverage_changed)

    automatic = await _admit_duplicate(queue_request, coverage_changed, offset=1)
    trace = Mock()
    sqlalchemy_event.listen(
        migration_engine.sync_engine, "before_cursor_execute", trace
    )

    try:
        page = await reader.read_page(cursor=None, size=4)
    finally:
        sqlalchemy_event.remove(
            migration_engine.sync_engine, "before_cursor_execute", trace
        )

    (candidate,) = page.candidates
    assert isinstance(candidate, CoverageBarrierCandidate)
    assert candidate.decision.id == automatic.id
    statements = [
        item.args[2]
        for item in trace.call_args_list
        if "inbox_processing_barriers" in item.args[2]
    ]
    assert len(statements) == 1
    assert "payload" not in statements[0]
    assert "headers" not in statements[0]
    assert "domain_events" not in statements[0]
    assert "FOR UPDATE" not in statements[0]

    await reconciler.process_page(cursor=None, size=4, stop=asyncio.Event())

    async with session.begin():
        holds = await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        assert holds.all() == [explicit.id] * 3


async def test_unknown_stored_schema_does_not_block_a_verified_checkpoint(
    queue_request: AsyncContainer,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
    caplog: pytest.LogCaptureFixture,
) -> None:
    session = await queue_request.get(WriteSession)
    reconciler = await queue_request.get(BarrierReconciler)
    other = replace(
        coverage_changed, guild_id="99", aggregate_id=str(uuid4()), event_id=uuid4()
    )

    await _apply(queue_request, coverage_changed)
    await _apply(queue_request, other)
    invalid = await _admit_duplicate(queue_request, coverage_changed)
    await _admit_duplicate(queue_request, other, offset=1)

    async with session.begin():
        await session.execute(
            update(DomainEventModel)
            .where(DomainEventModel.observation_id == coverage_changed.event_id)
            .values(schema_version=999)
        )

    await reconciler.process_page(cursor=None, size=2, stop=asyncio.Event())

    async with session.begin():
        holds = await session.scalars(select(InboxProcessingBarrierModel.quarantine_id))
        assert holds.all() == [invalid.id]

    assert [
        getattr(record, "quarantine_id", None)
        for record in caplog.records
        if record.getMessage() == "Inbox barrier release failed"
    ] == [invalid.id]
