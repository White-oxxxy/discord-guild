import asyncio
from collections.abc import AsyncIterator

import pytest
from alembic import command
from alembic.config import Config
from dishka import AsyncContainer
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.ports.history_position_allocator import HistoryPositionAllocator
from src.infra.adapters.history.exception import InvalidHistoryPositionCountException
from src.infra.adapters.transactional_manager.retry import TransactionRetry


@pytest.fixture
async def session(migration_engine: AsyncEngine) -> AsyncIterator[AsyncSession]:
    await asyncio.to_thread(command.upgrade, Config("alembic.ini"), "head")

    async with AsyncSession(migration_engine) as session:
        yield session


@pytest.fixture
async def allocator(
    container: AsyncContainer,
    session: AsyncSession,
) -> AsyncIterator[HistoryPositionAllocator]:
    async with container(context={AsyncSession: session}) as request:
        yield await request.get(HistoryPositionAllocator)


async def test_allocate_batches_per_guild(
    allocator: HistoryPositionAllocator,
    session: AsyncSession,
) -> None:
    async with session.begin():
        assert await allocator.allocate("11", 3) == range(1, 4)
        assert await allocator.allocate("22", 1) == range(1, 2)
        assert await allocator.allocate("11", 2) == range(4, 6)

    async with session.begin():
        assert await allocator.allocate("11", 1) == range(6, 7)
        assert await allocator.allocate("22", 2) == range(2, 4)


async def test_rollback_restores_first_and_existing_positions(
    allocator: HistoryPositionAllocator,
    session: AsyncSession,
) -> None:
    assert await allocator.allocate("11", 2) == range(1, 3)
    await session.commit()

    assert await allocator.allocate("11", 3) == range(3, 6)
    assert await allocator.allocate("22", 2) == range(1, 3)
    await session.rollback()

    assert await allocator.allocate("11", 1) == range(3, 4)
    assert await allocator.allocate("22", 1) == range(1, 2)


async def test_invalid_batch_keeps_counter_unchanged(
    allocator: HistoryPositionAllocator,
) -> None:
    assert await allocator.allocate("11", 1) == range(1, 2)

    for count in (0, -1, True):
        with pytest.raises(InvalidHistoryPositionCountException):
            await allocator.allocate("11", count)

    assert await allocator.allocate("11", 1) == range(2, 3)


async def test_history_position_uint64_limit(
    allocator: HistoryPositionAllocator,
    session: AsyncSession,
) -> None:
    maximum = 2**64 - 1

    async with session.begin():
        assert await allocator.allocate("11", maximum - 1) == range(1, maximum)

    with pytest.raises(IntegrityError):
        async with session.begin():
            await allocator.allocate("11", 2)

    assert await allocator.allocate("11", 1) == range(maximum, maximum + 1)


async def test_concurrent_batches_are_contiguous(
    container: AsyncContainer,
    session: AsyncSession,
) -> None:
    barrier = asyncio.Barrier(2)

    async def allocate(count: int) -> range:
        async with (
            AsyncSession(session.bind) as writer,
            container(context={AsyncSession: writer}) as request,
        ):
            allocator = await request.get(HistoryPositionAllocator)

            retry = await request.get(TransactionRetry)

            async def write() -> range:
                async with writer.begin():
                    return await allocator.allocate("11", count)

            await barrier.wait()

            return await retry.run(write)

    first, second = await asyncio.gather(allocate(2), allocate(3))

    assert len(first) == 2
    assert len(second) == 3
    assert sorted([*first, *second]) == [1, 2, 3, 4, 5]
