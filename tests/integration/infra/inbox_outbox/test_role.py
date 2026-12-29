import asyncio
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.ports.readers.member_role.reader import MemberRoleReader
from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.providers.infra.inbox_outbox import InboxSelectors
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.event.member import (
    MemberRoleDeletedDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.event.role import (
    GuildRoleChangedDomainEvent,
    GuildRoleCreatedDomainEvent,
    GuildRoleDeletedDomainEvent,
    GuildRoleDiscoveredDomainEvent,
)
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import OptimisticLockException
from src.domain.values.guild_role.base import RoleDetails, RoleKey
from src.domain.values.role import RoleDiscordIdValue
from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.candidate_reader import InboxPageReader
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
    ObservedMemberRoles,
)
from src.infra.adapters.message_broker.integration_events.guild_history import (
    GuildMemberRoleRecordedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberRoles,
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_role import (
    GuildRoleDeletedIntegrationEvent,
    GuildRoleSnapshotIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.db.convertors.outbox import OutboxMessageModelConvertor
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.outbox import OutboxCounterModel, OutboxMessageModel
from src.infra.db.session import WriteSession
from tests.factories.history import roles
from tests.factories.observations import member_update, role_update
from tests.fixtures.inbox_outbox import process_after_rollback

ROLE = StreamKey(
    aggregate_type=AggregateType.GUILD_ROLE,
    guild_id="11",
    entity_id="33",
)


async def _deliver(
    request: AsyncContainer,
    event: BaseIntegrationEvent,
    expected: MessageStatus = MessageStatus.PROCESSED,
) -> None:
    manager = await request.get(TransactionalManager)
    inbox = await request.get(Inbox)
    processor = await request.get(InboxProcessor)

    async with manager.transaction():
        await inbox.add(event, subscription=InboxSubscription.COMMAND)

    assert await processor.process_next() == expected


async def _role_publications(request: AsyncContainer) -> list[BaseIntegrationEvent]:
    session = await request.get(AsyncSession)
    mapper = await request.get(OutboxEventMapper)
    rows = await session.scalars(
        select(OutboxMessageModel)
        .where(OutboxMessageModel.aggregate_type == "GuildRole")
        .order_by(OutboxMessageModel.aggregate_version)
    )

    return [mapper.to_event(OutboxMessageModelConvertor.from_orm(row)) for row in rows]


async def test_create_update_delete_and_redelivery(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    changed = replace(role_update(role_observed), name="Staff", position=3)
    deleted = replace(role_update(changed), action="delete", name=None, position=None)

    await _deliver(queue_request, role_observed)
    await _deliver(queue_request, changed)
    await _deliver(queue_request, replace(role_observed, event_id=uuid4()))
    await _deliver(queue_request, deleted)
    await _deliver(queue_request, replace(deleted, event_id=uuid4()))
    await _deliver(queue_request, role_update(changed), MessageStatus.FAILED)
    await _deliver(
        queue_request,
        replace(role_update(deleted), name="Reopened", position=0),
        MessageStatus.FAILED,
    )

    async with manager.transaction():
        stream_id = await store.find_stream(ROLE)
        assert stream_id is not None

        for event in (role_observed, changed, deleted):
            assert await store.has_observation(stream_id, event.observation_id)

        history = await store.load(stream_id)
        opening, update, removal = history

        assert isinstance(opening, GuildRoleCreatedDomainEvent)
        assert opening.details == RoleDetails(name="Moderators", position=0)
        assert isinstance(update, GuildRoleChangedDomainEvent)
        assert isinstance(removal, GuildRoleDeletedDomainEvent)
        assert removal.observation.occurred_at is None
        assert removal.observation.stream_position == deleted.stream_position

        role = GuildRoleAggregate.rehydrate(history)

        assert role.details == RoleDetails(name="Staff", position=3)
        assert role.deleted_at == deleted.observed_at
        assert role.created_at is None
        assert role.creation_observed_at == role_observed.observed_at
        assert role.pull_events() == []

        publications = await _role_publications(queue_request)
        created, updated, closed = publications

        assert [event.aggregate_version for event in publications] == [1, 2, 3]
        assert all(event.aggregate_id == str(stream_id.value) for event in publications)
        assert all(event.source_context == "GuildDirectory" for event in publications)
        assert all(event.event_version == 1 for event in publications)

        assert isinstance(created, GuildRoleSnapshotIntegrationEvent)
        assert created.name == role_observed.name
        assert created.position == 0
        assert created.valid_from == role_observed.observed_at

        assert isinstance(updated, GuildRoleSnapshotIntegrationEvent)
        assert updated.name == changed.name
        assert updated.position == changed.position
        assert updated.valid_from == changed.observed_at

        assert isinstance(closed, GuildRoleDeletedIntegrationEvent)
        assert closed.event_id == removal.id
        assert closed.valid_from == deleted.observed_at


async def test_snapshot_without_changes_keeps_inbox_position(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    first = replace(
        role_observed,
        source="reconciliation",
        action="snapshot",
        delivery="import",
        sync_id=uuid4(),
    )
    repeated = replace(
        role_update(first),
        source="reconciliation",
        action="snapshot",
        delivery="import",
        sync_id=uuid4(),
    )

    await _deliver(queue_request, first)
    await _deliver(queue_request, repeated)

    async with manager.transaction():
        stream_id = await store.find_stream(ROLE)
        assert stream_id is not None

        (discovered,) = await store.load(stream_id)

        assert isinstance(discovered, GuildRoleDiscoveredDomainEvent)
        assert discovered.observation.observation_id == first.observation_id
        assert discovered.observation.source == first.source

        (snapshot,) = await _role_publications(queue_request)
        assert isinstance(snapshot, GuildRoleSnapshotIntegrationEvent)
        assert snapshot.valid_from == first.observed_at
        assert snapshot.aggregate_version == 1

        delivery = await session.scalar(
            select(InboxDeliveryModel).where(
                InboxDeliveryModel.event_id == repeated.event_id
            )
        )

        assert delivery is not None
        assert delivery.status == MessageStatus.PROCESSED
        assert delivery.message.payload["sync_id"] == str(repeated.sync_id)
        assert delivery.message.payload["stream_position"] == repeated.stream_position
        assert delivery.message.payload["observation_id"] == str(
            repeated.observation_id
        )


async def test_rejected_role_does_not_change_history(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)

    await _deliver(
        queue_request, replace(role_observed, position=None), MessageStatus.FAILED
    )

    async with manager.transaction():
        assert await store.find_stream(ROLE) is None

    first = role_update(role_observed)
    await _deliver(queue_request, first)
    await _deliver(
        queue_request, replace(role_observed, event_id=uuid4()), MessageStatus.FAILED
    )

    async with manager.transaction():
        stream_id = await store.find_stream(ROLE)
        assert stream_id is not None

        (opening,) = await store.load(stream_id)

        assert isinstance(opening, GuildRoleDiscoveredDomainEvent)
        assert opening.observation.observation_id == first.observation_id

        (snapshot,) = await _role_publications(queue_request)
        assert isinstance(snapshot, GuildRoleSnapshotIntegrationEvent)
        assert snapshot.valid_from == first.observed_at


async def test_rollback_role_and_retry(
    queue_request: AsyncContainer,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    store = await queue_request.get(EventStore)
    session = await queue_request.get(AsyncSession)
    handler = await queue_request.get(DirectoryObservationHandler)

    async with manager.transaction():
        await inbox.add(role_observed, subscription=InboxSubscription.COMMAND)

    async def fail(event: BaseIntegrationEvent) -> None:
        await handler.handle(event)
        raise RuntimeError("interrupted")

    processor = InboxProcessor(
        inbox,
        manager,
        fail,
        await queue_request.get(InboxPageReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=InboxSubscription.COMMAND,
    )

    with pytest.raises(RuntimeError, match="interrupted"):
        await processor.process_next()

    async with manager.transaction():
        assert await store.find_stream(ROLE) is None
        assert await _role_publications(queue_request) == []
        assert (
            await session.scalar(select(InboxDeliveryModel.status))
            == MessageStatus.PENDING
        )

    retry = await queue_request.get(InboxProcessor)

    assert await process_after_rollback(retry) == MessageStatus.PROCESSED

    async with manager.transaction():
        stream_id = await store.find_stream(ROLE)
        assert stream_id is not None
        assert await store.has_observation(stream_id, role_observed.observation_id)
        assert len(await store.load(stream_id)) == 1
        (snapshot,) = await _role_publications(queue_request)
        assert isinstance(snapshot, GuildRoleSnapshotIntegrationEvent)


async def test_delete_closes_only_active_assignments_in_one_guild(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
    role_key: RoleKey,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(MemberRoleReader)
    session = await queue_request.get(AsyncSession)

    first = replace(member_observed, discord_profile=None)
    second = replace(
        member_update(first), user_id="23", roles=ObservedMemberRoles(role_ids=("33",))
    )
    other = replace(member_update(second), guild_id="99", roles=second.roles)
    deleted = replace(
        role_update(role_update(role_observed)),
        action="delete",
        position=None,
        name=None,
    )

    for observation in (first, second, other):
        await _deliver(queue_request, observation)

    async with manager.transaction():
        affected = await reader.active_members(role_key)
        assert len(affected) == 2

        initial = set(await session.scalars(select(OutboxMessageModel.event_id)))
        assert len(initial) == 10

    await _deliver(queue_request, deleted)
    await _deliver(queue_request, replace(deleted, event_id=uuid4()))
    await _deliver(queue_request, replace(role_update(deleted), action="delete"))

    async with manager.transaction():
        assert await reader.active_members(role_key) == []

        for stream_id in affected:
            history = await store.load(stream_id)
            last = history[-1]
            member = GuildMemberAggregate.rehydrate(history)

            assert isinstance(last, MemberRoleDeletedDomainEvent)
            assert last.membership_id == member.membership_id
            assert last.observation.observation_id == deleted.observation_id
            assert last.observation.position == deleted.stream_position
            assert last.observation.observed_at == deleted.observed_at
            assert last.observation.source == deleted.source
            assert last.observation.delivery == deleted.delivery
            assert last.occurred_at is None
            assert last.role_id == role_key.role_id
            assert (
                sum(isinstance(e, MemberRoleDeletedDomainEvent) for e in history) == 1
            )
            assert member.key is not None
            assert member.roles == (
                roles("44") if member.key.user_id.value == "22" else roles()
            )

        other_key = StreamKey(
            aggregate_type=AggregateType.GUILD_MEMBER, guild_id="99", entity_id="23"
        )
        other_id = await store.find_stream(other_key)
        assert other_id is not None
        assert GuildMemberAggregate.rehydrate(
            await store.load(other_id)
        ).roles == roles("33")

        mapper = await queue_request.get(OutboxEventMapper)
        rows = await session.scalars(
            select(OutboxMessageModel).where(
                OutboxMessageModel.event_id.not_in(initial),
                OutboxMessageModel.aggregate_type == "GuildMember",
            )
        )
        published = [
            mapper.to_event(OutboxMessageModelConvertor.from_orm(row)) for row in rows
        ]
        snapshots = [
            e for e in published if isinstance(e, GuildMemberSnapshotIntegrationEvent)
        ]
        revisions = [
            e
            for e in published
            if isinstance(e, GuildMemberRoleRecordedIntegrationEvent)
        ]

        assert len(published) == 4
        assert {e.stream_position for e in revisions} == {6, 7}
        assert {e.user_id for e in revisions} == {"22", "23"}
        for revision in revisions:
            assert revision.action == "role_deleted"
            assert revision.role_id == "33"
            assert revision.observation_id == deleted.observation_id

        (closed,) = await _role_publications(queue_request)
        assert isinstance(closed, GuildRoleDeletedIntegrationEvent)
        assert closed.valid_from == deleted.observed_at
        assert closed.aggregate_version == 1

        assert len(snapshots) == 2
        assert {snapshot.aggregate_id for snapshot in snapshots} == {
            str(identity.value) for identity in affected
        }

        for snapshot in snapshots:
            assert isinstance(snapshot, GuildMemberSnapshotIntegrationEvent)
            assert snapshot.guild_id == "11"
            assert snapshot.valid_from == deleted.observed_at
            expected = ("44",) if snapshot.user_id == "22" else ()
            assert snapshot.roles == GuildMemberRoles(role_ids=expected)


async def test_removed_assignment_and_stale_reassignment(
    queue_request: AsyncContainer,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
    role_key: RoleKey,
) -> None:
    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(MemberRoleReader)
    removed = replace(
        member_update(member_observed), roles=ObservedMemberRoles(role_ids=("44",))
    )
    deleted = replace(
        role_update(role_update(role_observed)),
        action="delete",
        name=None,
        position=None,
    )
    stale = replace(member_update(member_update(removed)), roles=member_observed.roles)

    await _deliver(queue_request, member_observed)
    await _deliver(queue_request, removed)
    await _deliver(queue_request, deleted)
    await _deliver(queue_request, stale, MessageStatus.FAILED)

    async with manager.transaction():
        assert await reader.active_members(role_key) == []

        remaining = replace(role_key, role_id=RoleDiscordIdValue("44"))
        (stream_id,) = await reader.active_members(remaining)
        history = await store.load(stream_id)

        assert isinstance(history[-1], MemberRoleRemovedDomainEvent)
        assert not await store.has_observation(stream_id, deleted.observation_id)
        assert not await store.has_observation(stream_id, stale.observation_id)


@pytest.mark.parametrize("ordered", [False, True])
async def test_deletion_rollback_restores_assignments_and_snapshots(
    queue_request: AsyncContainer,
    config_path: Path,
    ordered: bool,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
    role_key: RoleKey,
) -> None:
    if ordered:
        with config_path.open("a") as config:
            config.write("""
[outbox.write]
enabled = true
max_rows = 1
max_payload_bytes = 1048576
""")

    manager = await queue_request.get(TransactionalManager)
    inbox = await queue_request.get(Inbox)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(MemberRoleReader)
    session = await queue_request.get(AsyncSession)
    handler = await queue_request.get(DirectoryObservationHandler)
    deleted = replace(
        role_update(role_observed), action="delete", name=None, position=None
    )

    await _deliver(queue_request, member_observed)

    async with manager.transaction():
        (stream_id,) = await reader.active_members(role_key)
        initial = set(await session.scalars(select(OutboxMessageModel.event_id)))

        counters = select(
            OutboxCounterModel.ordering_key, OutboxCounterModel.last_position
        )
        before = dict((await session.execute(counters)).all())

        await inbox.add(deleted, subscription=InboxSubscription.COMMAND)

    async def fail(event: BaseIntegrationEvent) -> None:
        await handler.handle(event)
        assert await reader.active_members(role_key) == []
        raise RuntimeError("interrupted")

    processor = InboxProcessor(
        inbox,
        manager,
        fail,
        await queue_request.get(InboxPageReader),
        selector=(await queue_request.get(InboxSelectors)).command,
        subscription=InboxSubscription.COMMAND,
    )

    with pytest.raises(RuntimeError, match="interrupted"):
        await processor.process_next()

    async with manager.transaction():
        assert dict((await session.execute(counters)).all()) == before
        assert await store.find_stream(ROLE) is None
        assert await reader.active_members(role_key) == [stream_id]
        assert not await store.has_observation(stream_id, deleted.observation_id)
        assert (
            set(await session.scalars(select(OutboxMessageModel.event_id))) == initial
        )

        status = await session.scalar(
            select(InboxDeliveryModel.status).where(
                InboxDeliveryModel.event_id == deleted.event_id
            )
        )
        assert status == MessageStatus.PENDING

    retry = await queue_request.get(InboxProcessor)
    assert await process_after_rollback(retry) == MessageStatus.PROCESSED

    async with manager.transaction():
        assert await reader.active_members(role_key) == []
        assert await store.has_observation(stream_id, deleted.observation_id)
        current = set(await session.scalars(select(OutboxMessageModel.event_id)))
        assert len(current - initial) == 3

        (closed,) = await _role_publications(queue_request)
        assert isinstance(closed, GuildRoleDeletedIntegrationEvent)
        assert closed.event_id in current - initial

        if ordered:
            rows = await session.execute(
                select(
                    OutboxMessageModel.event_type,
                    OutboxMessageModel.ordering_key,
                    OutboxMessageModel.ordering_position,
                ).where(OutboxMessageModel.event_id.not_in(initial))
            )
            positions = {kind: (key, position) for kind, key, position in rows}
            member_key, snapshot = positions["guild.member.snapshot"]
            role_key_name, deletion = positions["guild.role.deleted"]

            assert member_key is not None
            assert snapshot is not None
            assert role_key_name is not None
            assert member_key != role_key_name
            assert snapshot == before[member_key] + 1
            assert positions["guild.member_role.recorded"] == (member_key, snapshot + 1)
            assert deletion == 1
            assert dict((await session.execute(counters)).all()) == {
                **before,
                member_key: snapshot + 1,
                role_key_name: deletion,
            }


async def test_concurrent_departure_and_role_deletion(
    queue_request: AsyncContainer,
    container: AsyncContainer,
    migration_engine: AsyncEngine,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
    role_key: RoleKey,
) -> None:
    await _deliver(queue_request, member_observed)
    deleted = replace(
        role_update(role_observed), action="delete", name=None, position=None
    )
    left = replace(member_update(member_update(member_observed)), action="remove")
    barrier = asyncio.Barrier(2)

    async def apply(event: BaseIntegrationEvent) -> bool:
        async with (
            WriteSession(migration_engine) as session,
            container(context={AsyncSession: session}) as request,
        ):
            handler = await request.get(DirectoryObservationHandler)
            await barrier.wait()

            try:
                async with session.begin():
                    await handler.handle(event)

            except OptimisticLockException:
                return False

            except DBAPIError as err:
                if getattr(err.orig, "sqlstate", None) != "40001":
                    raise
                return False

            return True

    results = await asyncio.gather(apply(deleted), apply(left))
    assert any(results)

    for event, committed in zip((deleted, left), results, strict=True):
        if not committed:
            await _deliver(queue_request, event)

    manager = await queue_request.get(TransactionalManager)
    store = await queue_request.get(EventStore)
    reader = await queue_request.get(MemberRoleReader)

    async with manager.transaction():
        assert await reader.active_members(role_key) == []

        key = StreamKey(
            aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
        )
        stream_id = await store.find_stream(key)
        assert stream_id is not None
        history = await store.load(stream_id)

        assert GuildMemberAggregate.rehydrate(history).membership_id is None
        assert (
            sum(
                isinstance(
                    event,
                    (
                        MemberRoleDeletedDomainEvent,
                        MemberRoleEndedWithMembershipDomainEvent,
                    ),
                )
                and event.role_id == role_key.role_id
                for event in history
            )
            == 1
        )
