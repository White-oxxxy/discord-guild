import asyncio
import json
from dataclasses import replace
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from src.infra.adapters.inbox_outbox.config.settings import OutboxWriteSettings
from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.writing.writer import OutboxBatchWriter
from src.infra.adapters.message_broker.integration_events.discord_profile import (
    DiscordProfileSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.outbox import OutboxCounterModel, OutboxMessageModel


@pytest.fixture
async def sessions(migration_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    async with migration_engine.begin() as connection:
        for model in (OutboxCounterModel, OutboxMessageModel):
            await connection.run_sync(model.metadata.tables[model.__tablename__].create)

    return async_sessionmaker(migration_engine, expire_on_commit=False)


@pytest.fixture
def writer(outgoing: OutboxEventMapper) -> OutboxBatchWriter:
    return OutboxBatchWriter(
        _settings=OutboxWriteSettings(
            enabled=True, max_rows=2, max_payload_bytes=1048576
        ),
        _router=KafkaEventRouter(),
        _events=outgoing,
    )


async def test_positions_follow_input_per_route(
    sessions: async_sessionmaker[AsyncSession],
    writer: OutboxBatchWriter,
    outgoing: OutboxEventMapper,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
    profile_snapshot: DiscordProfileSnapshotIntegrationEvent,
) -> None:
    profile = replace(profile_snapshot, user_id=member_snapshot.guild_id)
    members = tuple(replace(member_snapshot, event_id=uuid4()) for _ in range(3))

    async with sessions.begin() as session:
        await writer.write(session, (members[0], profile, *members[1:]))

    async with sessions.begin() as session:
        rows = list(
            await session.scalars(
                select(OutboxMessageModel).order_by(
                    OutboxMessageModel.ordering_key,
                    OutboxMessageModel.ordering_position,
                )
            )
        )
        counters = list(
            await session.scalars(
                select(OutboxCounterModel.last_position).order_by(
                    OutboxCounterModel.ordering_key
                )
            )
        )

    assert counters == [3, 1]
    assert [row.ordering_position for row in rows] == [1, 2, 3, 1]

    for row, event in zip(rows, (*members, profile), strict=True):
        assert row.event_id == event.event_id
        assert row.payload == outgoing.to_message(event).payload
        assert row.event_created_at == event.accurate_at
        assert row.ordering_key is not None
        assert tuple(json.loads(row.ordering_key)) == KafkaEventRouter().route(event)


async def test_last_batch_failure_and_savepoint_reuse_positions(
    sessions: async_sessionmaker[AsyncSession],
    writer: OutboxBatchWriter,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    other = replace(member_snapshot, event_id=uuid4(), guild_id="12")
    second = replace(other, event_id=uuid4())

    with pytest.raises(IntegrityError):
        async with sessions.begin() as session:
            await writer.write(session, (member_snapshot, other, second, other))

    async with sessions.begin() as session:
        assert await session.scalar(select(OutboxCounterModel.last_position)) is None
        assert await session.scalar(select(OutboxMessageModel.id)) is None

        await writer.write(session, (other,))

        with pytest.raises(IntegrityError):
            async with session.begin_nested():
                await writer.write(session, (member_snapshot, second, other))

        await writer.write(session, (second,))

    async with sessions.begin() as session:
        assert list(
            await session.scalars(select(OutboxCounterModel.last_position))
        ) == [2]
        assert list(
            await session.scalars(
                select(OutboxMessageModel.ordering_position).order_by(
                    OutboxMessageModel.ordering_position
                )
            )
        ) == [1, 2]


async def test_concurrent_writes_preserve_ranges(
    sessions: async_sessionmaker[AsyncSession],
    writer: OutboxBatchWriter,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    ready = asyncio.Barrier(2)
    retry = TransactionRetry()

    async def publish(keys: tuple[str, ...]) -> None:
        events = tuple(
            replace(member_snapshot, event_id=uuid4(), guild_id=key) for key in keys
        )

        async def write() -> None:
            async with sessions.begin() as session:
                await writer.write(session, events)

        await ready.wait()
        await retry.run(write)

    async with asyncio.timeout(15), asyncio.TaskGroup() as group:
        group.create_task(publish(("11", "12") * 3))
        group.create_task(publish(("12", "11") * 3))

    async with sessions.begin() as session:
        positions = await session.scalars(
            select(OutboxMessageModel.ordering_position).order_by(
                OutboxMessageModel.ordering_key, OutboxMessageModel.ordering_position
            )
        )
        assert list(positions) == list(range(1, 7)) * 2
