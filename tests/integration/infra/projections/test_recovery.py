import asyncio
from dataclasses import replace
from unittest.mock import patch

import pytest
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from src.infra.adapters.event_store.sequences import EventSequences
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import EventSequenceModel
from src.infra.db.models.projection import ProjectionTargetModel
from src.infra.db.session import WriteSession
from src.infra.projections.control.checkpoints import ProjectionCheckpoints
from src.infra.projections.control.recovery import ProjectionTargetRecovery
from src.infra.projections.control.targets import ProjectionTargets
from src.infra.projections.control.types import (
    MEMBER_HISTORY_GROUP,
    ProjectionGroup,
    ProjectionRecoveryCursor,
)
from tests.factories.transaction import lost_commit_response

GROUP = MEMBER_HISTORY_GROUP


@pytest.fixture
async def recovery(
    migration_engine: AsyncEngine,
    projection_writes: async_sessionmaker[WriteSession],
) -> ProjectionTargetRecovery:
    async with migration_engine.begin() as connection:
        table = EventSequenceModel.metadata.tables["event_sequences"]
        await connection.run_sync(table.create)

    return ProjectionTargetRecovery(
        _sessions=projection_writes, _retry=TransactionRetry()
    )


async def test_recovery_pages_include_caught_up_keys_and_stop_at_original_boundary(
    recovery: ProjectionTargetRecovery,
    projection_writes: async_sessionmaker[WriteSession],
) -> None:
    assert (await recovery.process_page(GROUP, limit=2)).scanned == 0

    async with projection_writes.begin() as session:
        sequences = EventSequences(_session=session)
        checkpoints = ProjectionCheckpoints(_session=session)
        targets = ProjectionTargets(_session=session)

        for key in ("10", "20", "30", "40"):
            await sequences.allocate(GROUP.sequence_name, key, 5)

        await sequences.allocate("independent", "25", 7)
        await checkpoints.initialize_many(GROUP, ["10", "20", "30", "40"])
        await targets.mark_many(GROUP, {"10": 5, "20": 5, "30": 3})

        for key in ("10", "20", "30"):
            locked = await checkpoints.acquire(GROUP, key)
            assert locked is not None
            await checkpoints.advance(locked, through=2 if key == "30" else 5)

        await session.execute(
            delete(ProjectionTargetModel).where(
                ProjectionTargetModel.sequence_key.in_(["10", "20"])
            )
        )

    first = await recovery.process_page(GROUP, limit=2)
    assert first.scanned == 2
    assert first.restored == first.initialized == 0
    assert first.cursor == ProjectionRecoveryCursor(
        group=GROUP, after="20", through="40"
    )

    async with projection_writes.begin() as session:
        for key in ("15", "50"):
            await EventSequences(_session=session).allocate(GROUP.sequence_name, key, 2)

    second = await recovery.process_page(GROUP, limit=2, cursor=first.cursor)
    assert second.cursor is None
    assert second.scanned == second.restored == 2
    assert not second.missing_checkpoints

    async with projection_writes.begin() as session:
        current = await ProjectionCheckpoints(_session=session).acquire(GROUP, "30")
        assert current is not None
        assert current.applied_position == 2
        assert current.target_position == 5
        assert await ProjectionTargets(_session=session).keys(GROUP, limit=5) == [
            "30",
            "40",
        ]

    repeated = await recovery.process_page(GROUP, limit=10)
    assert repeated.restored == 0
    assert repeated.missing_checkpoints == ("15", "50")


async def test_missing_progress_requires_positive_evidence_in_same_transaction(
    recovery: ProjectionTargetRecovery,
    projection_writes: async_sessionmaker[WriteSession],
) -> None:
    other = replace(GROUP, generation=2)

    async with projection_writes.begin() as session:
        for key in ("11", "12", "13"):
            await EventSequences(_session=session).allocate(GROUP.sequence_name, key, 9)

        await ProjectionCheckpoints(_session=session).initialize(GROUP, "13")
        await ProjectionTargets(_session=session).mark(GROUP, "13", position=9)

    async def find_empty(
        session: WriteSession, group: ProjectionGroup, keys: tuple[str, ...]
    ) -> tuple[str, ...]:
        assert session.in_transaction()
        assert group == other
        assert keys == ("11", "12", "13")
        return "11", "13", "outside-page"

    page = await recovery.process_page(other, limit=4, find_empty=find_empty)
    assert page.initialized == page.restored == 2
    assert page.missing_checkpoints == ("12",)

    async with projection_writes.begin() as session:
        checkpoints = ProjectionCheckpoints(_session=session)
        targets = ProjectionTargets(_session=session)
        assert await targets.keys(other, limit=4) == ["11", "13"]
        assert await targets.keys(GROUP, limit=4) == ["13"]
        assert await checkpoints.acquire(other, "12") is None
        assert await checkpoints.acquire(other, "outside-page") is None

        locked = await checkpoints.acquire(other, "11")
        assert locked is not None
        assert locked.applied_position == 0
        assert locked.target_position == 9


async def test_progress_or_target_ahead_of_event_store_is_reported_without_rewind(
    recovery: ProjectionTargetRecovery,
    projection_writes: async_sessionmaker[WriteSession],
) -> None:
    async with projection_writes.begin() as session:
        checkpoints = ProjectionCheckpoints(_session=session)

        for key in ("11", "12", "13"):
            await EventSequences(_session=session).allocate(GROUP.sequence_name, key, 4)

        await checkpoints.initialize_many(GROUP, ["11", "12", "13"])
        await ProjectionTargets(_session=session).mark_many(GROUP, {"11": 7, "12": 8})
        current = await checkpoints.acquire(GROUP, "11")
        assert current is not None
        await checkpoints.advance(current, through=7)
        await session.execute(
            delete(ProjectionTargetModel).where(
                ProjectionTargetModel.sequence_key == "11"
            )
        )

    page = await recovery.process_page(GROUP, limit=4)
    assert page.ahead_of_source == ("11", "12")
    assert page.restored == 1

    async with projection_writes.begin() as session:
        checkpoints = ProjectionCheckpoints(_session=session)
        first = await checkpoints.acquire(GROUP, "11")
        second = await checkpoints.acquire(GROUP, "12")
        assert first is not None and second is not None
        assert first.applied_position == 7 and first.target_position is None
        assert second.applied_position == 0 and second.target_position == 8


async def test_late_recovery_preserves_a_newer_target_from_live_writer(
    recovery: ProjectionTargetRecovery,
    projection_writes: async_sessionmaker[WriteSession],
) -> None:
    async with projection_writes.begin() as session:
        await EventSequences(_session=session).allocate(GROUP.sequence_name, "11", 5)

    appended = False

    async def interleave(
        _session: WriteSession, group: ProjectionGroup, keys: tuple[str, ...]
    ) -> tuple[str, ...]:
        nonlocal appended

        if not appended:
            async with projection_writes.begin() as writer:
                await EventSequences(_session=writer).allocate(
                    group.sequence_name, "11", 4
                )
                await ProjectionTargets(_session=writer).mark(group, "11", position=9)
            appended = True

        return keys

    async with asyncio.timeout(5):
        result = await recovery.process_page(GROUP, limit=1, find_empty=interleave)

    assert appended
    assert result.initialized == 1
    assert result.restored == 0
    assert (await recovery.process_page(GROUP, limit=1)).restored == 0

    async with projection_writes() as session:
        row = ProjectionTargetModel
        assert await session.scalar(select(row.target_position)) == 9
        assert await session.scalar(select(EventSequenceModel.last_position)) == 9


async def test_serialization_failure_repeats_the_entire_page_in_a_new_transaction(
    recovery: ProjectionTargetRecovery,
    projection_writes: async_sessionmaker[WriteSession],
) -> None:
    async with projection_writes.begin() as writer:
        await EventSequences(_session=writer).allocate(GROUP.sequence_name, "11", 5)

    attempts: list[WriteSession] = []

    async def find_empty(
        session: WriteSession, group: ProjectionGroup, keys: tuple[str, ...]
    ) -> tuple[str, ...]:
        assert group == GROUP
        attempts.append(session)
        return keys

    original = ProjectionTargets.mark_many

    async def interrupt(
        targets: ProjectionTargets, group: ProjectionGroup, positions: dict[str, int]
    ) -> int:
        restored = await original(targets, group, positions)

        if len(attempts) == 1:
            await attempts[0].execute(
                text("SELECT crdb_internal.force_retry('1h'::INTERVAL)")
            )

        return restored

    with patch.object(ProjectionTargets, "mark_many", interrupt):
        page = await recovery.process_page(GROUP, limit=1, find_empty=find_empty)

    assert len(attempts) == 2
    assert attempts[0] is not attempts[1]
    assert page.initialized == page.restored == 1
    assert (await recovery.process_page(GROUP, limit=1)).restored == 0


@pytest.mark.parametrize("committed", [False, True])
async def test_unknown_commit_is_resolved_by_rechecking_the_same_page(
    recovery: ProjectionTargetRecovery,
    projection_writes: async_sessionmaker[WriteSession],
    committed: bool,
) -> None:
    async with projection_writes.begin() as session:
        await EventSequences(_session=session).allocate(GROUP.sequence_name, "11", 5)
        await ProjectionCheckpoints(_session=session).initialize(GROUP, "11")

    with lost_commit_response(committed=committed):
        await recovery.process_page(GROUP, limit=1)

    observed = await recovery.process_page(GROUP, limit=1)
    assert observed.restored == int(not committed)

    async with projection_writes.begin() as session:
        current = await ProjectionCheckpoints(_session=session).acquire(GROUP, "11")
        assert current is not None
        assert current.applied_position == 0
        assert current.target_position == 5
