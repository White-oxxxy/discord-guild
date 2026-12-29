import asyncio

import pytest
from alembic import command
from alembic.config import Config
from alembic.util.exc import CommandError
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.models.event_store import EventSequenceModel
from src.infra.db.models.projection import (
    ProjectionCheckpointModel,
    ProjectionSignalLimitModel,
    ProjectionTargetModel,
)


async def test_migration_preserves_sequences_without_assuming_progress(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0030")

    async with migration_engine.begin() as connection:
        await connection.execute(
            text("INSERT INTO event_sequences VALUES ('member-history', '11', 9)")
        )

    await asyncio.to_thread(command.upgrade, config, "0031")
    await asyncio.to_thread(command.check, config)

    async with migration_engine.begin() as connection:
        budget = ProjectionSignalLimitModel
        limits = await connection.execute(
            select(budget.projection_group, budget.turn, budget.next_at)
        )
        name, turn, next_at = limits.one()

        assert (name, turn) == ("member-history", 0)
        assert next_at.tzinfo is not None
        assert await connection.scalar(select(EventSequenceModel.last_position)) == 9
        assert await connection.scalar(select(ProjectionCheckpointModel)) is None
        assert await connection.scalar(select(ProjectionTargetModel)) is None

    for statement in (
        (
            "INSERT INTO projection_checkpoints "
            "(projection_group, generation, sequence_name, sequence_key, applied_position) "
            "VALUES ('history', 1, 'member-history', '11', -1)"
        ),
        "INSERT INTO projection_targets VALUES ('history', 0, 'member-history', '11', 1)",
        "INSERT INTO projection_targets VALUES ('history', 1, 'member-history', '', 1)",
        "INSERT INTO projection_targets VALUES ('history', 1, 'member-history', '11', 0)",
        (
            "INSERT INTO projection_targets VALUES "
            "('history', 1, 'member-history', '11', 18446744073709551616)"
        ),
        "UPDATE projection_signal_limits SET turn = -1",
    ):
        with pytest.raises(IntegrityError):
            async with migration_engine.begin() as connection:
                await connection.execute(text(statement))

    await asyncio.to_thread(command.downgrade, config, "0030")

    async with migration_engine.connect() as connection:
        assert await connection.scalar(select(EventSequenceModel.last_position)) == 9
        assert not await connection.scalar(
            text(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name IN "
                "('projection_targets', 'projection_checkpoints', 'projection_signal_limits'))"
            )
        )


async def test_downgrade_preserves_pending_targets_and_checkpoints(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0031")

    async with migration_engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO projection_targets VALUES ('history', 1, 'events', '11', 7)"
            )
        )

    with pytest.raises(CommandError, match="nonempty projection"):
        await asyncio.to_thread(command.downgrade, config, "0030")

    async with migration_engine.begin() as connection:
        assert (
            await connection.scalar(select(ProjectionTargetModel.target_position)) == 7
        )
        await connection.execute(text("DELETE FROM projection_targets"))
        await connection.execute(
            text(
                "INSERT INTO projection_checkpoints "
                "(projection_group, generation, sequence_name, sequence_key, applied_position) "
                "VALUES ('history', 1, 'events', '11', 7)"
            )
        )

    with pytest.raises(CommandError, match="nonempty projection"):
        await asyncio.to_thread(command.downgrade, config, "0030")

    async with migration_engine.connect() as connection:
        assert (
            await connection.scalar(select(ProjectionCheckpointModel.applied_position))
            == 7
        )
        assert await connection.scalar(select(ProjectionSignalLimitModel.turn)) == 0
