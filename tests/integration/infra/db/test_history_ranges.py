import asyncio
from dataclasses import replace
from decimal import Decimal

import pytest
from dishka import AsyncContainer
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.bootstrap.ioc.container import create_container
from src.domain.event_store.base import MEMBER_HISTORY, EventStore
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey
from src.domain.values.user import UserDiscordIdValue
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import DomainEventModel, EventSequenceEntryModel
from src.infra.db.policies.stream import StreamKeyPolicy
from tests.factories.history_ranges import history_heads, history_ranges
from tests.factories.member_history import make_confirmation, make_discovery
from tests.ioc.database import engine_provider


async def timestamp(engine: AsyncEngine) -> Decimal:
    async with engine.connect() as connection:
        return (
            await connection.execute(text("SELECT cluster_logical_timestamp()"))
        ).scalar_one()


async def test_history_ranges_follow_commits(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    engine = migration_engine
    session = await queue_request.get(AsyncSession)
    store = await queue_request.get(EventStore)
    first = make_discovery(member_key)
    origin = await timestamp(engine)

    async with session.begin():
        first.aggregate_id = await store.get_or_create_stream(
            StreamKeyPolicy.for_event(first)
        )

    empty = await timestamp(engine)
    await store.save([first], expected_version=AggregateVersion.initial())
    await session.rollback()
    rolled_back = await timestamp(engine)

    async with session.begin():
        await store.save(
            [first, make_confirmation(first)],
            expected_version=AggregateVersion.initial(),
        )

    committed = await timestamp(engine)
    before = await history_heads(engine, origin)
    opened = await history_heads(engine, empty)
    unchanged = await history_heads(engine, rolled_back)
    after = await history_heads(engine, committed)

    assert history_ranges(before, opened) == (
        {first.aggregate_id.value: range(1, 1)},
        {},
    )
    assert history_ranges(opened, unchanged) == ({}, {})
    assert history_ranges(unchanged, after) == (
        {first.aggregate_id.value: range(1, 3)},
        {(MEMBER_HISTORY, "11"): range(1, 3)},
    )

    with pytest.raises(AssertionError, match="Missing history head"):
        history_ranges(after, replace(after, cut=after.cut + 1, streams={}))

    with pytest.raises(AssertionError, match="History head regressed"):
        history_ranges(
            after,
            replace(after, cut=after.cut + 1, sequences={(MEMBER_HISTORY, "11"): 1}),
        )


async def test_parallel_streams_share_one_history_range(
    migration_engine: AsyncEngine,
    queue_request: AsyncContainer,
    member_key: MemberKey,
) -> None:
    engine = migration_engine
    origin = await timestamp(engine)
    retry = TransactionRetry()

    async with create_container(engine_provider(engine)) as app:

        async def append(user: str) -> None:
            async with app() as request:
                session = await request.get(AsyncSession)
                store = await request.get(EventStore)
                event = make_discovery(
                    replace(member_key, user_id=UserDiscordIdValue(user))
                )

                async with session.begin():
                    event.aggregate_id = await store.get_or_create_stream(
                        StreamKeyPolicy.for_event(event)
                    )
                    await store.save(
                        [event], expected_version=AggregateVersion.initial()
                    )

        await asyncio.gather(
            retry.run(lambda: append("22")), retry.run(lambda: append("23"))
        )

    cut = await timestamp(engine)
    streams, sequences = history_ranges(
        await history_heads(engine, origin), await history_heads(engine, cut)
    )
    assert len(streams) == 2
    assert sequences == {(MEMBER_HISTORY, "11"): range(1, 3)}

    session = await queue_request.get(AsyncSession)
    async with session.begin():
        events = await session.execute(
            select(DomainEventModel.aggregate_id, DomainEventModel.aggregate_version)
        )
        positions = await session.scalars(select(EventSequenceEntryModel.position))
        assert set(events) == {
            (key, version) for key, versions in streams.items() for version in versions
        }
        assert sorted(positions) == [1, 2]
