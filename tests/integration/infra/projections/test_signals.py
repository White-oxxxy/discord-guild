import asyncio
from dataclasses import replace
from datetime import timedelta

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.db.models.projection import ProjectionSignalLimitModel
from src.infra.db.session import WriteSession
from src.infra.projections.control.signals import ProjectionSignalLimiter
from src.infra.projections.control.targets import ProjectionTargets
from src.infra.projections.control.types import (
    MEMBER_HISTORY_GROUP,
    ProjectionSignalSlot,
)


async def test_concurrent_senders_share_one_turn_and_rotate_after_expiry(
    projection_writes: async_sessionmaker[WriteSession],
    projection_limiter: ProjectionSignalLimiter,
) -> None:
    group = MEMBER_HISTORY_GROUP

    async with projection_writes.begin() as writer:
        targets = ProjectionTargets(_session=writer)

        for key in ("11", "12", "13", "14", "15"):
            await targets.mark(group, key, position=1)

    start = asyncio.Barrier(8)

    async def send() -> list[ProjectionSignalSlot] | None:
        sender = replace(projection_limiter)
        await start.wait()
        slots = await sender.acquire(group, partitions=4)

        return list(slots) if slots is not None else None

    results = await asyncio.gather(*(send() for _ in range(8)))

    assert results.count(None) == 7
    assert [slots for slots in results if slots is not None] == [
        [ProjectionSignalSlot(slot=i, partition=i, width=4) for i in range(4)]
    ]

    assert await projection_limiter.acquire(group, partitions=4) is None

    async with projection_writes.begin() as session:
        row = ProjectionSignalLimitModel
        assert await session.scalar(select(row.turn)) == 1

        await session.execute(update(row).values(next_at=func.now()))

    slots = await projection_limiter.acquire(group, partitions=4)
    assert slots is not None
    assert [signal.partition for signal in slots] == [1, 2, 3, 0]


@pytest.mark.parametrize(
    ("ready", "partitions", "expected"),
    [(0, 4, 0), (1, 4, 1), (2, 4, 2), (5, 2, 2), (7, 8, 4)],
)
async def test_width_uses_only_distinct_keys_of_this_group_and_generation(
    projection_writes: async_sessionmaker[WriteSession],
    projection_limiter: ProjectionSignalLimiter,
    ready: int,
    partitions: int,
    expected: int,
) -> None:
    group = MEMBER_HISTORY_GROUP

    async with projection_writes.begin() as writer:
        targets = ProjectionTargets(_session=writer)

        for key in range(ready):
            await targets.mark(group, str(key), position=1)
            await targets.mark(group, str(key), position=2)

        for other in (
            replace(group, generation=2),
            replace(group, sequence_name="alternate"),
            replace(group, projection_group="other"),
        ):
            await targets.mark(other, "99", position=3)

    slots = await projection_limiter.acquire(group, partitions=partitions)

    assert slots is not None
    assert list(slots) == [
        ProjectionSignalSlot(slot=i, partition=i, width=expected)
        for i in range(expected)
    ]
    assert list(slots) == []
    assert (
        await projection_limiter.acquire(replace(group, generation=2), partitions=4)
        is None
    )


async def test_missing_budget_does_not_create_one_or_allow_sending(
    projection_writes: async_sessionmaker[WriteSession],
    projection_limiter: ProjectionSignalLimiter,
) -> None:
    group = replace(MEMBER_HISTORY_GROUP, projection_group="missing")

    async with projection_writes.begin() as writer:
        await ProjectionTargets(_session=writer).mark(group, "11", position=1)

    assert await projection_limiter.acquire(group, partitions=4) is None

    async with projection_writes() as session:
        assert await session.get(ProjectionSignalLimitModel, "missing") is None


async def test_abandoned_turn_expires_without_another_commit_from_the_writer(
    projection_writes: async_sessionmaker[WriteSession],
    projection_limiter: ProjectionSignalLimiter,
) -> None:
    group = MEMBER_HISTORY_GROUP

    async with projection_writes.begin() as writer:
        await ProjectionTargets(_session=writer).mark(group, "11", position=9)

    async with projection_writes() as reader:
        before = await reader.scalar(select(func.now()))

    abandoned = await projection_limiter.acquire(group, partitions=4)
    assert abandoned is not None

    async with projection_writes() as reader:
        row = await reader.get(ProjectionSignalLimitModel, group.projection_group)
        assert row is not None
        assert before is not None
        assert row.next_at >= before + timedelta(seconds=1)

    await asyncio.sleep(1)

    next_turn = await projection_limiter.acquire(group, partitions=4)
    assert next_turn is not None
    assert [signal.partition for signal in next_turn] == [1]
    assert list(abandoned) == []


async def test_paused_sender_drops_remaining_slots_after_new_turn(
    projection_writes: async_sessionmaker[WriteSession],
    projection_limiter: ProjectionSignalLimiter,
) -> None:
    group = MEMBER_HISTORY_GROUP
    now = 15.0
    sender = replace(projection_limiter, _clock=lambda: now)

    async with projection_writes.begin() as writer:
        targets = ProjectionTargets(_session=writer)
        await targets.mark(group, "11", position=2)
        await targets.mark(group, "12", position=2)

    original = await sender.acquire(group, partitions=4)
    assert original is not None
    assert next(original).partition == 0

    async with projection_writes.begin() as session:
        await session.execute(
            update(ProjectionSignalLimitModel).values(next_at=func.now())
        )

    now += 1
    current = await projection_limiter.acquire(group, partitions=4)

    assert current is not None
    assert [slot.partition for slot in current] == [1, 2]
    assert list(original) == []
