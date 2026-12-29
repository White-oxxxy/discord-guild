import asyncio
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.db.convertors.outbox import OutboxMessageModelConvertor
from src.infra.db.models.outbox import OutboxMessageModel
from tests.factories.outbox_order import OutboxExperiment, WriteMode


@pytest.mark.parametrize(
    "mode", [WriteMode.CURRENT, WriteMode.POSITIONS, WriteMode.COMBINED]
)
@pytest.mark.parametrize("barrier", ["locked", "failed", "processing", "sending"])
async def test_member_order_across_aggregates(
    migration_engine: AsyncEngine,
    outgoing: OutboxEventMapper,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
    mode: WriteMode,
    barrier: str,
) -> None:
    queue = await OutboxExperiment.create(migration_engine, mode=mode)
    sessions = async_sessionmaker(migration_engine)
    first = outgoing.to_message(member_snapshot)
    second = outgoing.to_message(
        replace(
            member_snapshot,
            event_id=uuid4(),
            aggregate_id=str(uuid4()),
            user_id="23",
            membership_id=uuid4(),
            accurate_at=member_snapshot.accurate_at + timedelta(seconds=1),
        )
    )
    other = outgoing.to_message(
        replace(
            member_snapshot,
            event_id=uuid4(),
            aggregate_id=str(uuid4()),
            guild_id="12",
            membership_id=uuid4(),
            accurate_at=member_snapshot.accurate_at + timedelta(seconds=2),
        )
    )

    async with sessions.begin() as writer:
        await queue.append(writer, "11", [first, second])
        await queue.append(writer, "12", [other])

        if barrier not in ("locked", "sending"):
            await writer.execute(
                update(OutboxMessageModel)
                .where(OutboxMessageModel.event_id == first.event_id)
                .values(status=MessageStatus(barrier.upper()))
            )

    async with sessions() as sender:
        if barrier in ("locked", "sending"):
            assert await queue.claim(sender) == first.event_id

        if barrier == "sending":
            await sender.execute(
                update(OutboxMessageModel)
                .where(OutboxMessageModel.event_id == first.event_id)
                .values(status=MessageStatus.PROCESSING)
            )

        async with asyncio.timeout(5), sessions.begin() as worker:
            candidate = await queue.claim(worker)
            assert candidate == (
                other.event_id if mode != WriteMode.CURRENT else second.event_id
            )

        await sender.rollback()

    if barrier in ("locked", "sending"):
        async with sessions.begin() as retry:
            assert await queue.claim(retry) == first.event_id


@pytest.mark.parametrize(
    "mode", [WriteMode.POSITIONS, WriteMode.PREPARED, WriteMode.COMBINED]
)
async def test_rollback_reuses_range_and_positions_override_timestamps(
    mode: WriteMode,
    migration_engine: AsyncEngine,
    outgoing: OutboxEventMapper,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    queue = await OutboxExperiment.create(migration_engine, mode=mode)
    first = outgoing.to_message(member_snapshot)
    second = outgoing.to_message(
        replace(
            member_snapshot,
            event_id=uuid4(),
            aggregate_id=str(uuid4()),
            user_id="23",
            membership_id=uuid4(),
            accurate_at=member_snapshot.accurate_at - timedelta(seconds=1),
        )
    )

    async with AsyncSession(migration_engine) as session:
        await queue.append(session, "11", [first, second])
        await session.rollback()

        async with session.begin():
            await queue.append(session, "11", [first])

        with pytest.raises(IntegrityError):
            async with session.begin():
                await queue.append(session, "11", [second, replace(first, id=uuid4())])

        async with session.begin():
            await queue.append(session, "11", [second])

        async with session.begin():
            positions = await session.scalars(
                select(queue.messages.c.ordering_position).order_by(
                    queue.messages.c.ordering_position
                )
            )
            assert list(positions) == [1, 2]

            rows = await session.scalars(select(OutboxMessageModel))
            assert {
                row.event_id: OutboxMessageModelConvertor.from_orm(row) for row in rows
            } == {
                first.event_id: first,
                second.event_id: second,
            }

            assert await queue.claim(session) == first.event_id
            await session.execute(
                update(OutboxMessageModel)
                .where(OutboxMessageModel.event_id == first.event_id)
                .values(status=MessageStatus.PUBLISHED)
            )

        async with session.begin():
            assert await queue.claim(session) == second.event_id


async def test_failed_heads_do_not_hide_next_page(
    migration_engine: AsyncEngine,
    outgoing: OutboxEventMapper,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    queue = await OutboxExperiment.create(migration_engine, mode=WriteMode.POSITIONS)
    sessions = async_sessionmaker(migration_engine)
    available = outgoing.to_message(member_snapshot)

    async with sessions.begin() as writer:
        for index in range(16):
            guild = str(index + 100)
            blocked = outgoing.to_message(
                replace(
                    member_snapshot,
                    guild_id=guild,
                    event_id=uuid4(),
                    aggregate_id=str(uuid4()),
                    membership_id=uuid4(),
                    accurate_at=member_snapshot.accurate_at - timedelta(seconds=1),
                )
            )
            await queue.append(
                writer, guild, [replace(blocked, status=MessageStatus.FAILED)]
            )

        await queue.append(writer, member_snapshot.guild_id, [available])

    async with sessions.begin() as sender:
        assert await queue.claim(sender) == available.event_id
