import asyncio
from dataclasses import replace

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from src.infra.adapters.event_store.sequences import EventSequences
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import EventSequenceModel
from src.infra.db.models.projection import (
    ProjectionCheckpointModel,
    ProjectionTargetModel,
)
from src.infra.db.session import WriteSession
from src.infra.projections.control.checkpoints import ProjectionCheckpoints
from src.infra.projections.control.exception import (
    InvalidProjectionPositionException,
    StaleProjectionCheckpointException,
)
from src.infra.projections.control.targets import (
    ProjectionTargetCleanup,
    ProjectionTargets,
)
from src.infra.projections.control.types import (
    MEMBER_HISTORY_GROUP,
    ProjectionCheckpoint,
)


async def test_bulk_writes_preserve_existing_progress_across_batch_boundaries(
    projection_writes: async_sessionmaker[WriteSession],
) -> None:
    group = MEMBER_HISTORY_GROUP
    keys = [str(number) for number in range(1000, 1501)]

    async with projection_writes.begin() as writer:
        targets = ProjectionTargets(_session=writer)
        checkpoints = ProjectionCheckpoints(_session=writer)

        assert await checkpoints.initialize_many(group, keys) == len(keys)
        assert await targets.mark_many(group, dict.fromkeys(keys, 5)) == len(keys)

        for key in (keys[0], keys[-1]):
            current = await checkpoints.acquire(group, key)
            assert current is not None
            await checkpoints.advance(current, through=4)

        assert await checkpoints.initialize_many(group, keys) == 0
        updates = {**dict.fromkeys(keys, 3), keys[-1]: 9}
        assert await targets.mark_many(group, updates) == 1

    async with projection_writes.begin() as reader:
        checkpoint = ProjectionCheckpointModel
        target = ProjectionTargetModel
        progress = select(checkpoint.applied_position).order_by(checkpoint.sequence_key)
        positions = select(target.target_position).order_by(target.sequence_key)

        assert list(await reader.scalars(progress)) == [4, *([0] * 499), 4]
        assert list(await reader.scalars(positions)) == [*([5] * 500), 9]


async def test_target_and_checkpoint_can_share_the_writers_transaction(
    migration_engine: AsyncEngine,
    projection_writes: async_sessionmaker[WriteSession],
) -> None:
    group = MEMBER_HISTORY_GROUP

    async with migration_engine.begin() as connection:
        table = EventSequenceModel.metadata.tables["event_sequences"]
        await connection.run_sync(table.create)

    async with projection_writes() as writer:
        sequences = EventSequences(_session=writer)
        positions = await sequences.allocate(group.sequence_name, "11", 5)
        await ProjectionCheckpoints(_session=writer).initialize(group, "11")
        await ProjectionTargets(_session=writer).mark(
            group, "11", position=positions[-1]
        )
        await writer.rollback()

    async with projection_writes.begin() as session:
        assert (
            await session.get(EventSequenceModel, (group.sequence_name, "11")) is None
        )
        assert (
            await ProjectionCheckpoints(_session=session).acquire(group, "11") is None
        )
        assert await ProjectionTargets(_session=session).keys(group, limit=1) == []


async def test_ready_page_and_cleanup_share_the_full_projection_key(
    projection_writes: async_sessionmaker[WriteSession],
    projection_cleanup: ProjectionTargetCleanup,
) -> None:
    group = MEMBER_HISTORY_GROUP
    others = (
        replace(group, generation=2),
        replace(group, projection_group="independent"),
        replace(group, sequence_name="alternate"),
    )

    async with projection_writes.begin() as writer:
        targets = ProjectionTargets(_session=writer)
        checkpoints = ProjectionCheckpoints(_session=writer)

        for scope in (group, *others):
            assert await checkpoints.initialize(scope, "11")
            await targets.mark(scope, "11", position=9)

        for key in ("13", "10", "12"):
            await targets.mark(group, key, position=5)

        await targets.mark(group, "11", position=8)
        await targets.mark(group, "11", position=9)

    async with projection_writes.begin() as worker:
        targets = ProjectionTargets(_session=worker)
        checkpoints = ProjectionCheckpoints(_session=worker)
        assert await targets.keys(group, limit=2) == ["10", "11"]
        assert await targets.keys(group, limit=4, after="11", through="12") == ["12"]

        locked = await checkpoints.acquire(group, "11")
        assert locked is not None
        assert locked == ProjectionCheckpoint(
            group=group, sequence_key="11", applied_position=0, target_position=9
        )
        await checkpoints.advance(locked, through=9)

    for other in others:
        assert not await projection_cleanup.clear_completed(other, "11")

    assert await projection_cleanup.clear_completed(group, "11")
    assert not await projection_cleanup.clear_completed(group, "11")

    async with projection_writes.begin() as worker:
        targets = ProjectionTargets(_session=worker)
        checkpoints = ProjectionCheckpoints(_session=worker)
        assert await targets.keys(group, limit=4) == ["10", "12", "13"]

        for other in others:
            assert await targets.keys(other, limit=4) == ["11"]

        assert not await checkpoints.initialize(group, "11")
        current = await checkpoints.acquire(group, "11")
        assert current is not None
        assert current == replace(locked, applied_position=9, target_position=None)

        with pytest.raises(InvalidProjectionPositionException):
            await checkpoints.advance(current, through=10)


async def test_missing_and_busy_checkpoints_are_not_cleared_or_reinitialized(
    projection_writes: async_sessionmaker[WriteSession],
    projection_cleanup: ProjectionTargetCleanup,
) -> None:
    group = MEMBER_HISTORY_GROUP

    async with projection_writes.begin() as writer:
        targets = ProjectionTargets(_session=writer)
        checkpoints = ProjectionCheckpoints(_session=writer)

        for key in ("11", "12", "13"):
            await targets.mark(group, key, position=3)

        assert await checkpoints.initialize(group, "11")
        assert await checkpoints.initialize(group, "12")

    assert not await projection_cleanup.clear_completed(group, "13")

    async with projection_writes.begin() as first:
        locked = await ProjectionCheckpoints(_session=first).acquire(group, "11")
        assert locked is not None

        async with asyncio.timeout(2), projection_writes.begin() as second:
            checkpoints = ProjectionCheckpoints(_session=second)
            assert await checkpoints.acquire(group, "11") is None
            assert await checkpoints.acquire(group, "13") is None

            other = await checkpoints.acquire(group, "12")
            assert other is not None
            await checkpoints.advance(other, through=3)

    assert await projection_cleanup.clear_completed(group, "12")

    async with projection_writes.begin() as worker:
        assert (
            await ProjectionCheckpoints(_session=worker).acquire(group, "11") == locked
        )
        assert await ProjectionTargets(_session=worker).keys(group, limit=4) == [
            "11",
            "13",
        ]


async def test_rollback_and_stale_checkpoint_cancel_all_writes_in_the_batch(
    projection_writes: async_sessionmaker[WriteSession],
    projection_cleanup: ProjectionTargetCleanup,
) -> None:
    group = MEMBER_HISTORY_GROUP

    async with projection_writes.begin() as writer:
        await ProjectionCheckpoints(_session=writer).initialize(group, "11")
        await ProjectionTargets(_session=writer).mark(group, "11", position=5)

    async with projection_writes() as worker:
        checkpoints = ProjectionCheckpoints(_session=worker)
        initial = await checkpoints.acquire(group, "11")
        assert initial is not None
        await checkpoints.advance(initial, through=5)
        await worker.rollback()

    assert not await projection_cleanup.clear_completed(group, "11")

    async with projection_writes.begin() as worker:
        checkpoints = ProjectionCheckpoints(_session=worker)
        assert await checkpoints.acquire(group, "11") == initial
        await checkpoints.advance(initial, through=2)

    with pytest.raises(StaleProjectionCheckpointException):
        async with projection_writes.begin() as worker:
            await ProjectionTargets(_session=worker).mark(group, "12", position=1)
            await ProjectionCheckpoints(_session=worker).advance(initial, through=5)

    async with projection_writes.begin() as worker:
        assert await ProjectionTargets(_session=worker).keys(group, limit=4) == ["11"]
        current = await ProjectionCheckpoints(_session=worker).acquire(group, "11")
        assert current == replace(initial, applied_position=2)

    assert not await projection_cleanup.clear_completed(group, "11")


async def test_new_target_survives_concurrent_progress_and_delayed_cleanup(
    projection_writes: async_sessionmaker[WriteSession],
    projection_cleanup: ProjectionTargetCleanup,
) -> None:
    group = MEMBER_HISTORY_GROUP

    async with projection_writes.begin() as writer:
        await ProjectionCheckpoints(_session=writer).initialize(group, "11")
        await ProjectionTargets(_session=writer).mark(group, "11", position=1)

    appended = False

    async def finish_first() -> None:
        nonlocal appended

        async with projection_writes.begin() as worker:
            checkpoints = ProjectionCheckpoints(_session=worker)
            current = await checkpoints.acquire(group, "11")
            assert current is not None

            if not appended:
                async with projection_writes.begin() as writer:
                    await ProjectionTargets(_session=writer).mark(
                        group, "11", position=2
                    )
                appended = True

            await checkpoints.advance(current, through=1)

    async with asyncio.timeout(5):
        await TransactionRetry().run(finish_first)

    assert not await projection_cleanup.clear_completed(group, "11")

    async with projection_writes.begin() as worker:
        checkpoints = ProjectionCheckpoints(_session=worker)
        current = await checkpoints.acquire(group, "11")
        assert current is not None
        assert current == ProjectionCheckpoint(
            group=group, sequence_key="11", applied_position=1, target_position=2
        )
        await checkpoints.advance(current, through=2)

    assert await projection_cleanup.clear_completed(group, "11")


async def test_progress_supports_unsigned_event_store_positions(
    projection_writes: async_sessionmaker[WriteSession],
    projection_cleanup: ProjectionTargetCleanup,
) -> None:
    group = MEMBER_HISTORY_GROUP
    last = 2**64 - 1

    async with projection_writes.begin() as writer:
        await ProjectionCheckpoints(_session=writer).initialize(group, "11")
        await ProjectionTargets(_session=writer).mark(group, "11", position=last)

    for position in (last - 1, last):
        async with projection_writes.begin() as worker:
            checkpoints = ProjectionCheckpoints(_session=worker)
            locked = await checkpoints.acquire(group, "11")
            assert locked is not None
            assert locked.target_position == last
            await checkpoints.advance(locked, through=position)

    assert await projection_cleanup.clear_completed(group, "11")
