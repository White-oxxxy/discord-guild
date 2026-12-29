import asyncio

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from tests.factories.projection_sweep import ProjectionSweep, Visit

GUILDS = tuple(str(i) for i in range(100, 133))


@pytest.fixture
async def sweep(migration_engine: AsyncEngine) -> ProjectionSweep:
    selector = ProjectionSweep(
        sessions=async_sessionmaker(migration_engine), clock=lambda: 0.0
    )
    await selector.queue.create(migration_engine)

    async with selector.sessions.begin() as writer:
        for guild in GUILDS:
            await selector.queue.append(writer, guild)

    return selector


@pytest.mark.parametrize("rotating", [False, True], ids=["first_page", "cursor"])
async def test_busy_prefix(sweep: ProjectionSweep, rotating: bool) -> None:
    async with sweep.sessions.begin() as writer:
        for guild in GUILDS[:16]:
            for _ in range(3):
                await sweep.queue.append(writer, guild)

    visited = []

    for _ in range(3):
        first: list[str] = []
        if not rotating:
            async with sweep.sessions.begin() as reader:
                first = await sweep.queue.candidates(reader)

        for index in range(16):
            guild = await sweep.next_key() if rotating else first[index]
            assert guild is not None
            assert await sweep.visit(guild) == Visit.ADVANCED
            visited.append(guild)

    if rotating:
        assert visited == [*GUILDS, *GUILDS[:15]]
    else:
        assert visited == list(GUILDS[:16]) * 3

    print(f"rotating={rotating} attempts={len(visited)} distinct={len(set(visited))}")


async def test_busy_checkpoints_are_skipped_until_next_sweep(
    sweep: ProjectionSweep,
) -> None:
    async with asyncio.timeout(10), sweep.sessions.begin() as owner:
        for guild in GUILDS[:16]:
            assert await sweep.queue.claim(owner, guild) == (0, 1)

        for guild in GUILDS:
            assert await sweep.next_key() == guild
            expected = Visit.SKIPPED if guild in GUILDS[:16] else Visit.ADVANCED
            assert await sweep.visit(guild) == expected

    for guild in GUILDS[:16]:
        assert await sweep.next_key() == guild
        assert await sweep.visit(guild) == Visit.ADVANCED

    assert await sweep.next_key() is None


async def test_sweep_keeps_upper_bound_and_resumes_after_expiry(
    sweep: ProjectionSweep,
) -> None:
    now = 0.0
    sweep.clock = lambda: now
    assert await sweep.next_key() == "100"
    assert len(sweep.pending) == 15

    async with sweep.sessions.begin() as writer:
        await sweep.queue.append(writer, "099")
        await sweep.queue.append(writer, "133")

    now = 1.0
    assert await sweep.next_key() == "101"
    assert len(sweep.pending) == 15

    for guild in GUILDS[2:]:
        assert await sweep.next_key() == guild

    assert await sweep.next_key() == "099"
    assert sweep.through == "133"

    sweep.reset()
    assert not sweep.pending
    assert sweep.through is None
    assert sweep.after == ""


async def test_disappearing_boundary_and_stale_work(sweep: ProjectionSweep) -> None:
    assert await sweep.next_key() == "100"

    async with sweep.sessions.begin() as other:
        for guild in GUILDS[1:]:
            await sweep.queue.advance(other, guild, 0, 1)

    async with sweep.sessions.begin() as cleaner:
        for guild in GUILDS[2:]:
            await sweep.queue.clear_completed(cleaner, guild)

    assert await sweep.next_key() == "101"
    assert await sweep.visit("101") == Visit.STALE

    for guild in GUILDS[2:16]:
        assert await sweep.next_key() == guild
        assert await sweep.visit(guild) == Visit.SKIPPED

    assert await sweep.next_key() == "100"
    assert await sweep.visit("100") == Visit.ADVANCED
    assert await sweep.next_key() is None

    async with sweep.sessions.begin() as reader:
        assert await reader.scalar(text("SELECT count(*) FROM ready")) == 0


async def test_two_workers_recheck_the_same_page(sweep: ProjectionSweep) -> None:
    other = ProjectionSweep(sessions=sweep.sessions, clock=sweep.clock)

    async with asyncio.timeout(10):
        for guild in GUILDS[:16]:
            assert await sweep.next_key() == guild
            assert await other.next_key() == guild

            outcomes = await asyncio.gather(sweep.visit(guild), other.visit(guild))
            assert outcomes.count(Visit.ADVANCED) == 1

    async with sweep.sessions.begin() as reader:
        positions = await reader.scalars(
            text("SELECT applied FROM checkpoints ORDER BY guild")
        )
        assert positions.all() == [1] * 16 + [0] * 17
        assert await sweep.queue.candidates(reader) == list(GUILDS[16:32])
