import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import delete, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.models.event_store import EventSequenceModel
from src.infra.db.models.projection import ProjectionSignalLimitModel


@pytest.mark.parametrize("turn", [7, None], ids=["change-seed", "delete-seed"])
async def test_each_case_starts_with_migrated_data(
    migrated_engine: AsyncEngine,
    turn: int | None,
) -> None:
    head = ScriptDirectory.from_config(Config("alembic.ini")).get_current_head()
    limit = ProjectionSignalLimitModel
    member_history = limit.projection_group == "member-history"
    initial_turn = select(limit.turn).where(member_history)
    position = select(EventSequenceModel.last_position)

    async with migrated_engine.begin() as connection:
        assert (
            await connection.scalar(text("SELECT version_num FROM alembic_version"))
            == head
        )
        assert await connection.scalar(initial_turn) == 0
        assert await connection.scalar(position) is None

        await connection.execute(
            insert(EventSequenceModel).values(
                sequence_name="member-history",
                sequence_key="11",
                last_position=1,
            )
        )

        if turn is None:
            await connection.execute(delete(limit).where(member_history))
        else:
            await connection.execute(
                update(limit).where(member_history).values(turn=turn)
            )

    async with migrated_engine.connect() as reader:
        assert await reader.scalar(position) == 1
        assert await reader.scalar(initial_turn) == turn
