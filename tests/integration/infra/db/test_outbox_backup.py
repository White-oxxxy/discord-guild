import asyncio
import os
from dataclasses import replace
from datetime import timedelta
from time import perf_counter
from uuid import UUID, uuid4

import asyncpg
import pytest
from dishka import AsyncContainer
from sqlalchemy import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from src.application.command.directory_sync.check import (
    DirectorySyncCheck,
    DirectorySyncProgress,
)
from src.application.command.member.snapshots import SnapshotFactory
from src.application.command.role.snapshots import RoleSnapshotFactory
from src.bootstrap.ioc.container import create_container
from src.domain.aggregates.directory_sync.base import GuildDirectorySyncAggregate
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.event.member import GuildMemberLeftDomainEvent
from src.domain.event.role import GuildRoleDeletedDomainEvent
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.values.entity import EntityIdValue
from src.infra.adapters.inbox_outbox.convertors.outbox.events import (
    DirectoryEventConvertor,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.processors.inbox import InboxProcessor
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.discord_profile import (
    DiscordProfileSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_history import (
    GuildHistoryIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_role import (
    GuildRoleSnapshotIntegrationEvent,
)
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from tests.factories.history_archive import (
    Publications,
    pending,
    revise,
    verify_history,
)
from tests.factories.observations import member_update, role_update, single_member_sync
from tests.ioc.database import engine_provider


def eligible(current: Publications, archived: Publications) -> Publications:
    return {key: event for key, event in current.items() if archived.get(key) == event}


async def deliver(request: AsyncContainer, *events: DirectoryObservation) -> None:
    session = await request.get(AsyncSession)
    inbox = await request.get(Inbox)
    processor = await request.get(InboxProcessor)

    for event in events:
        async with session.begin():
            await inbox.add(event, subscription=InboxSubscription.COMMAND)

        assert await processor.process_next() is MessageStatus.PROCESSED


async def verify_single_member_sync(
    request: AsyncContainer,
    snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    session = await request.get(AsyncSession)
    store = await request.get(EventStore)
    check = await request.get(DirectorySyncCheck)
    key = StreamKey(
        aggregate_type=AggregateType.GUILD_DIRECTORY_SYNC,
        guild_id=snapshot.guild_id,
        entity_id=str(snapshot.sync_id),
    )

    async with session.begin():
        stream = await store.find_stream(key)
        assert stream is not None
        run = GuildDirectorySyncAggregate.rehydrate(await store.load(stream))

        assert await check.evaluate(run) == DirectorySyncProgress(
            status="matched",
            expected_count=1,
            processed_count=1,
            member_count=1,
        )


async def verify_snapshot(
    request: AsyncContainer,
    snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    session = await request.get(AsyncSession)
    store = await request.get(EventStore)
    convertor = await request.get(DirectoryEventConvertor)
    stream = EntityIdValue(UUID(snapshot.aggregate_id))

    async with session.begin():
        history = await store.load(stream)

    assert snapshot.aggregate_version is not None
    assert 0 < snapshot.aggregate_version <= len(history)
    member = GuildMemberAggregate.rehydrate(history[: snapshot.aggregate_version])
    assert member.pull_events() == []

    recovered = convertor.from_member(
        SnapshotFactory.from_member(
            member,
            valid_from=snapshot.valid_from,
            sync_id=snapshot.sync_id,
        )
    )
    assert recovered.event_id != snapshot.event_id
    assert (
        replace(
            recovered,
            event_id=snapshot.event_id,
            accurate_at=snapshot.accurate_at,
        )
        == snapshot
    )

    if recovered.sync_id is not None:
        await verify_single_member_sync(request, recovered)


async def backup_and_restore(
    admin: asyncpg.Connection,
    database: str,
    backup: str,
    *,
    incremental: bool,
    cockroach_url: str,
    captured: asyncio.Event | None = None,
) -> Publications:
    cut = await admin.fetchval("SELECT cluster_logical_timestamp()")
    if captured is not None:
        captured.set()

    destination = "INTO LATEST IN" if incremental else "INTO"
    restored = f"test_{uuid4().hex}"
    started = perf_counter()

    await admin.execute(
        f"BACKUP DATABASE {database} {destination} '{backup}' AS OF SYSTEM TIME {cut}"
    )
    backed_up = perf_counter()

    await admin.execute(
        f"RESTORE DATABASE {database} FROM LATEST IN '{backup}' "
        f"WITH new_db_name = '{restored}'"
    )
    recovered = perf_counter()
    engine = create_async_engine(make_url(cockroach_url).set(database=restored))

    try:
        async with create_container(engine_provider(engine)) as app, app() as request:
            archived = await pending(request)
            await verify_history(request, archived)

            for event in archived.values():
                if isinstance(event, GuildMemberSnapshotIntegrationEvent):
                    await verify_snapshot(request, event)

            assert await pending(request) == archived

        checked = perf_counter()
        print(
            f"incremental={incremental} archived={len(archived)} "
            f"backup={backed_up - started:.3f}s "
            f"restore={recovered - backed_up:.3f}s "
            f"verify={checked - recovered:.3f}s"
        )
        return archived

    finally:
        await engine.dispose()


@pytest.mark.skipif(
    bool(os.getenv("TEST_COCKROACH_URL")), reason="Container-local backup only"
)
async def test_only_restorable_publications_are_eligible(
    cockroach_url: str,
    queue_request: AsyncContainer,
    queue_database: str,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    directory = await queue_request.get(DirectoryObservationHandler)
    departure = replace(member_update(member_observed), action="remove")

    async with session.begin():
        await directory.handle(member_observed)

    prefix = await pending(queue_request)
    assert any(event.event_type == "guild.member.snapshot" for event in prefix.values())
    url = make_url(cockroach_url)
    backup = f"nodelocal://1/test_{uuid4().hex}"
    admin = await asyncpg.connect(
        url.set(drivername="postgresql").render_as_string(hide_password=False)
    )

    try:
        captured = asyncio.Event()
        async with asyncio.TaskGroup() as tasks:
            first = tasks.create_task(
                backup_and_restore(
                    admin,
                    queue_database,
                    backup,
                    incremental=False,
                    cockroach_url=cockroach_url,
                    captured=captured,
                )
            )
            await captured.wait()

            async with session.begin():
                await directory.handle(departure)

            committed = perf_counter()
            await revise(queue_request, departure)

        current = await pending(queue_request)
        assert current.keys() > prefix.keys()
        assert eligible(current, first.result()) == first.result() == prefix
        assert not eligible(current, {})

        snapshot = next(
            event
            for event in prefix.values()
            if event.event_type == "guild.member.snapshot"
        )
        changed = replace(
            snapshot, accurate_at=snapshot.accurate_at + timedelta(seconds=1)
        )
        assert not eligible({snapshot.event_id: changed}, first.result())

        assert any(
            event.event_type == "guild.membership.ended" for event in current.values()
        )
        assert any(
            isinstance(event, GuildHistoryIntegrationEvent) and event.retracted
            for event in current.values()
        )

        second = await backup_and_restore(
            admin,
            queue_database,
            backup,
            incremental=True,
            cockroach_url=cockroach_url,
        )
        assert eligible(current, second) == second == current
        print(f"since_departure={perf_counter() - committed:.3f}s")

        assert await pending(queue_request) == current
    finally:
        await admin.close()


async def verify_role_and_profile(
    request: AsyncContainer, original: Publications
) -> None:
    session = await request.get(AsyncSession)
    store = await request.get(EventStore)
    convertor = await request.get(DirectoryEventConvertor)

    async with session.begin():
        role_id = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_ROLE, guild_id="55", entity_id="33"
            )
        )
        profile_id = await store.find_stream(
            StreamKey(aggregate_type=AggregateType.DISCORD_PROFILE, entity_id="22")
        )
        assert role_id is not None and profile_id is not None

        roles = await store.load(role_id)
        profiles = await store.load(profile_id)

    deletion = roles[-1]
    assert isinstance(deletion, GuildRoleDeletedDomainEvent)
    assert convertor.from_role_deletion(deletion) == original[deletion.id]

    snapshots = [
        event
        for event in original.values()
        if isinstance(
            event,
            (GuildRoleSnapshotIntegrationEvent, DiscordProfileSnapshotIntegrationEvent),
        )
    ]
    assert len(snapshots) == 3

    for snapshot in snapshots:
        version = snapshot.aggregate_version
        assert version is not None

        if isinstance(snapshot, GuildRoleSnapshotIntegrationEvent):
            role = GuildRoleAggregate.rehydrate(roles[:version])
            assert role.pull_events() == []
            rebuilt = convertor.from_role(RoleSnapshotFactory.from_role(role))

        else:
            profile = DiscordProfileAggregate.rehydrate(profiles[:version])
            assert profile.pull_events() == []
            rebuilt = convertor.from_profile(SnapshotFactory.from_profile(profile))

        assert rebuilt.event_id != snapshot.event_id
        assert rebuilt.accurate_at != snapshot.accurate_at
        assert (
            replace(
                rebuilt, event_id=snapshot.event_id, accurate_at=snapshot.accurate_at
            )
            == snapshot
        )


@pytest.mark.skipif(
    bool(os.getenv("TEST_COCKROACH_URL")), reason="Container-local backup only"
)
async def test_event_store_only_preserves_history_and_departure_identity(
    cockroach_url: str,
    queue_request: AsyncContainer,
    queue_database: str,
    member_observed: GuildMemberObservedIntegrationEvent,
    role_observed: GuildRoleObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    directory = await queue_request.get(DirectoryObservationHandler)
    departure = replace(member_update(member_observed), action="remove")

    role = replace(role_observed, guild_id="55")
    changed = replace(role_update(role), name="Staff", position=3)
    deleted = replace(role_update(changed), action="delete", name=None, position=None)

    async with session.begin():
        await directory.handle(role)
        await directory.handle(changed)
        await directory.handle(deleted)
        await directory.handle(member_observed)
        await directory.handle(departure)

    await revise(queue_request, departure)
    original = await pending(queue_request)
    assert {event.event_type for event in original.values()} == {
        "guild.membership.recorded",
        "guild.member_role.recorded",
        "guild.membership.ended",
        "guild.member.snapshot",
        "guild.role.snapshot",
        "guild.role.deleted",
        "discord.profile.snapshot",
    }

    snapshot = next(
        event
        for event in original.values()
        if isinstance(event, GuildMemberSnapshotIntegrationEvent)
    )

    names = {
        "aggregate_streams",
        "domain_events",
        "event_sequences",
        "event_sequence_entries",
    }
    tables = ", ".join(f"{queue_database}.public.{name}" for name in sorted(names))
    restored = f"test_{uuid4().hex}"
    backup = f"nodelocal://1/{restored}"
    url = make_url(cockroach_url)
    admin = await asyncpg.connect(
        url.set(drivername="postgresql").render_as_string(hide_password=False)
    )
    engine = create_async_engine(url.set(database=restored))

    try:
        await admin.execute(f"BACKUP TABLE {tables} INTO '{backup}'")
        await admin.execute(f"CREATE DATABASE {restored}")
        await admin.execute(
            f"RESTORE TABLE {tables} FROM LATEST IN '{backup}' WITH into_db = '{restored}'"
        )
        rows = await admin.fetch(
            f"SELECT table_name FROM {restored}.information_schema.tables WHERE table_schema = 'public'"
        )
        assert {row["table_name"] for row in rows} == names

        async with create_container(engine_provider(engine)) as app, app() as request:
            await verify_history(request, original)
            await verify_role_and_profile(request, original)
            copy = await request.get(AsyncSession)
            store = await request.get(EventStore)
            convertor = await request.get(DirectoryEventConvertor)
            key = StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER, guild_id="11", entity_id="22"
            )

            async with copy.begin():
                stream = await store.find_stream(key)
                assert stream is not None
                events = await store.load(stream)

            left = next(
                event
                for event in events
                if isinstance(event, GuildMemberLeftDomainEvent)
            )
            assert convertor.from_departure(left) == original[left.id]

            assert snapshot.aggregate_version is not None
            member = GuildMemberAggregate.rehydrate(
                events[: snapshot.aggregate_version]
            )
            assert member.last_observation is not None
            assert member.pull_events() == []

            rebuilt = convertor.from_member(
                SnapshotFactory.from_member(
                    member,
                    valid_from=member.last_observation.observed_at,
                    sync_id=None,
                )
            )
            assert rebuilt.event_id != snapshot.event_id
            assert (
                replace(
                    rebuilt,
                    event_id=snapshot.event_id,
                    accurate_at=snapshot.accurate_at,
                )
                == snapshot
            )
    finally:
        await engine.dispose()
        await admin.close()


@pytest.mark.skipif(
    bool(os.getenv("TEST_COCKROACH_URL")), reason="Container-local backup only"
)
async def test_two_sync_snapshots_share_history_but_need_independent_backup_coverage(
    cockroach_url: str,
    queue_request: AsyncContainer,
    queue_database: str,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    session = await queue_request.get(AsyncSession)
    inbox = await queue_request.get(Inbox)
    store = await queue_request.get(EventStore)
    key = StreamKey(
        aggregate_type=AggregateType.GUILD_MEMBER,
        guild_id=member_observed.guild_id,
        entity_id=member_observed.user_id,
    )
    initial = replace(member_observed, stream_position=1)
    first_start, first, first_end = single_member_sync(initial, after=initial)
    second_start, second, second_end = single_member_sync(initial, after=first_end)

    await deliver(queue_request, initial)

    async with session.begin():
        stream = await store.find_stream(key)
        assert stream is not None
        original = await store.load(stream)

    await deliver(queue_request, first_start, first, first_end)

    backup = f"nodelocal://1/test_{uuid4().hex}"
    url = make_url(cockroach_url)
    admin = await asyncpg.connect(
        url.set(drivername="postgresql").render_as_string(hide_password=False)
    )
    try:
        archived = await backup_and_restore(
            admin,
            queue_database,
            backup,
            incremental=False,
            cockroach_url=cockroach_url,
        )

        await deliver(queue_request, second_start, second, second_end)

        async with session.begin():
            assert await store.load(stream) == original

        current = await pending(queue_request)
        snapshots = [
            event
            for event in current.values()
            if isinstance(event, GuildMemberSnapshotIntegrationEvent)
        ]
        by_sync = {event.sync_id: event for event in snapshots}
        assert len(snapshots) == len(by_sync) == 3
        assert set(by_sync) == {None, first.sync_id, second.sync_id}
        assert len({event.aggregate_id for event in snapshots}) == 1
        assert {event.aggregate_version for event in snapshots} == {len(original)}
        assert len({event.membership_id for event in snapshots}) == 1

        earlier = by_sync[first.sync_id]
        later = by_sync[second.sync_id]
        assert earlier.event_id != later.event_id
        assert earlier.valid_from == first.observed_at
        assert later.valid_from == second.observed_at
        assert current.keys() - archived.keys() == {later.event_id}
        assert eligible(current, archived) == archived

        for mismatched in (
            replace(earlier, sync_id=second.sync_id),
            replace(earlier, valid_from=later.valid_from),
        ):
            assert not eligible({earlier.event_id: mismatched}, archived)

        covered = await backup_and_restore(
            admin,
            queue_database,
            backup,
            incremental=True,
            cockroach_url=cockroach_url,
        )
        assert eligible(current, covered) == current == covered

        async with session.begin():
            assert not await inbox.add_if_new(
                second, subscription=InboxSubscription.COMMAND
            )

        assert await pending(queue_request) == current
    finally:
        await admin.close()
