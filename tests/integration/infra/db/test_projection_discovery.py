import asyncio

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from src.infra.adapters.transactional_manager.retry import TransactionRetry
from tests.factories.projection_discovery import Discovery, ProjectionExperiment


@pytest.mark.parametrize("mode", list(Discovery))
async def test_new_position_during_completion(
    migration_engine: AsyncEngine, mode: Discovery
) -> None:
    experiment = ProjectionExperiment(mode)
    await experiment.create(migration_engine)
    sessions = async_sessionmaker(migration_engine)

    async with sessions.begin() as writer:
        assert await experiment.append(writer, "11") == 1

    async with sessions.begin() as reader:
        assert await experiment.candidates(reader) == ["11"]
        assert await reader.scalar(text("SHOW transaction_isolation")) == "serializable"

    attempts = 0

    async def complete_first() -> None:
        nonlocal attempts
        attempts += 1

        async with sessions.begin() as worker:
            claimed = await experiment.claim(worker, "11")
            assert claimed == (0, 1 if attempts == 1 else 2)

            if attempts == 1:
                async with sessions.begin() as writer:
                    assert await experiment.append(writer, "11") == 2

            await experiment.finish(worker, "11", 0, 1)

    async with asyncio.timeout(10):
        await TransactionRetry().run(complete_first)

    async with sessions.begin() as worker:
        assert await experiment.candidates(worker) == ["11"]
        assert await experiment.claim(worker, "11") == (1, 2)
        await experiment.finish(worker, "11", 1, 2)

    async with sessions.begin() as worker:
        assert await experiment.candidates(worker) == []
        assert await experiment.claim(worker, "11") is None

    print(f"mode={mode} retries={attempts - 1}")


@pytest.mark.parametrize("mode", list(Discovery))
async def test_partial_page_rollback_and_competing_workers(
    migration_engine: AsyncEngine, mode: Discovery
) -> None:
    experiment = ProjectionExperiment(mode)
    await experiment.create(migration_engine)
    sessions = async_sessionmaker(migration_engine)

    async with sessions.begin() as writer:
        await experiment.append(writer, "11")
        await experiment.append(writer, "11")
        await experiment.append(writer, "22")

    async with sessions() as worker:
        assert await experiment.claim(worker, "11") == (0, 2)
        await experiment.finish(worker, "11", 0, 1)
        await worker.rollback()

    async with sessions.begin() as worker:
        assert await experiment.claim(worker, "11") == (0, 2)
        await experiment.finish(worker, "11", 0, 1)

    async with asyncio.timeout(10), sessions.begin() as first:
        assert await experiment.candidates(first) == ["11", "22"]
        assert await experiment.claim(first, "11") == (1, 2)

        async with sessions.begin() as second:
            assert await experiment.claim(second, "11") is None
            assert await experiment.claim(second, "22") == (0, 1)
            await experiment.finish(second, "22", 0, 1)

        await experiment.finish(first, "11", 1, 2)

    async with sessions.begin() as worker:
        assert await experiment.candidates(worker) == []


@pytest.mark.parametrize("mode", list(Discovery))
async def test_rollback_after_last_position(
    migration_engine: AsyncEngine, mode: Discovery
) -> None:
    experiment = ProjectionExperiment(mode)
    await experiment.create(migration_engine)
    sessions = async_sessionmaker(migration_engine)

    async with sessions.begin() as writer:
        await experiment.append(writer, "11")

    async with sessions() as worker:
        assert await experiment.claim(worker, "11") == (0, 1)
        await experiment.finish(worker, "11", 0, 1)
        assert await experiment.candidates(worker) == []
        await worker.rollback()

    async with sessions.begin() as worker:
        assert await experiment.candidates(worker) == ["11"]
        assert await experiment.claim(worker, "11") == (0, 1)
        await experiment.finish(worker, "11", 0, 1)

    async with sessions.begin() as writer:
        assert await experiment.append(writer, "11") == 2

    async with sessions.begin() as worker:
        assert await experiment.candidates(worker) == ["11"]
        assert await experiment.claim(worker, "11") == (1, 2)


@pytest.mark.parametrize("new_work", [False, True])
async def test_restart_after_checkpoint_before_cleanup(
    migration_engine: AsyncEngine, new_work: bool
) -> None:
    experiment = ProjectionExperiment(Discovery.TARGET)
    await experiment.create(migration_engine)
    sessions = async_sessionmaker(migration_engine)

    async with sessions.begin() as writer:
        await experiment.append(writer, "11")

    async with sessions.begin() as worker:
        assert await experiment.claim(worker, "11") == (0, 1)
        await experiment.advance(worker, "11", 0, 1)

    async with sessions.begin() as reader:
        assert await experiment.candidates(reader) == ["11"]
        assert await experiment.claim(reader, "11") is None

    if new_work:
        async with sessions.begin() as writer:
            await experiment.append(writer, "11")

    async with sessions.begin() as restarted:
        await experiment.clear_completed(restarted, "11")

    async with sessions.begin() as worker:
        if new_work:
            assert await experiment.candidates(worker) == ["11"]
            assert await experiment.claim(worker, "11") == (1, 2)
            await experiment.advance(worker, "11", 1, 2)
        else:
            assert await experiment.candidates(worker) == []

    for _ in range(2):
        async with sessions.begin() as cleanup:
            await experiment.clear_completed(cleanup, "11")
            assert await experiment.candidates(cleanup) == []


async def test_cleanup_does_not_pass_rolled_back_checkpoint(
    migration_engine: AsyncEngine,
) -> None:
    experiment = ProjectionExperiment(Discovery.TARGET)
    await experiment.create(migration_engine)
    sessions = async_sessionmaker(migration_engine)

    async with sessions.begin() as writer:
        await experiment.append(writer, "11")

    async with sessions() as worker:
        await experiment.advance(worker, "11", 0, 1)
        await worker.rollback()

    async with sessions.begin() as cleanup:
        await experiment.clear_completed(cleanup, "11")
        assert await experiment.candidates(cleanup) == ["11"]
        assert await experiment.claim(cleanup, "11") == (0, 1)
