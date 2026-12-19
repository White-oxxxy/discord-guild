from collections.abc import AsyncIterator

import pytest
from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from src.application.ports.transactional_manager import TransactionalManager


@pytest.fixture
async def transaction_table(
    database_engine: AsyncEngine,
    database_schema: str,
) -> AsyncIterator[str]:
    table = f"{database_schema}_transactions"

    async with database_engine.begin() as connection:
        await connection.exec_driver_sql(f"CREATE TABLE {table} (id INT8 PRIMARY KEY)")

    try:
        yield table
    finally:
        async with database_engine.begin() as connection:
            await connection.exec_driver_sql(f"DROP TABLE {table}")


async def test_commit_and_rollback(
    database_request: AsyncContainer,
    database_engine: AsyncEngine,
    transaction_table: str,
) -> None:
    manager = await database_request.get(TransactionalManager)
    session = await database_request.get(AsyncSession)
    insert = text(f"INSERT INTO {transaction_table} (id) VALUES (:id)")

    await session.execute(insert, {"id": 1})
    await manager.commit()

    with pytest.raises(RuntimeError, match="operation failed"):
        async with manager.transaction():
            await session.execute(insert, {"id": 2})
            raise RuntimeError("operation failed")

    assert not session.in_transaction()

    async with database_engine.connect() as connection:
        rows = await connection.scalars(text(f"SELECT id FROM {transaction_table}"))

        assert rows.all() == [1]


async def test_nested_rollback_preserves_outer_transaction(
    database_request: AsyncContainer,
    database_engine: AsyncEngine,
    transaction_table: str,
) -> None:
    manager = await database_request.get(TransactionalManager)
    session = await database_request.get(AsyncSession)
    insert = text(f"INSERT INTO {transaction_table} (id) VALUES (:id)")

    async with manager.transaction():
        await session.execute(insert, {"id": 1})

        with pytest.raises(RuntimeError, match="nested operation failed"):
            async with manager.transaction(nested=True):
                await session.execute(insert, {"id": 2})
                raise RuntimeError("nested operation failed")

        await session.execute(insert, {"id": 3})

    async with database_engine.connect() as connection:
        rows = await connection.scalars(
            text(f"SELECT id FROM {transaction_table} ORDER BY id")
        )

        assert rows.all() == [1, 3]
