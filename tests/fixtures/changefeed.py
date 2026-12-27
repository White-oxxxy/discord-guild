import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.models.base import BaseModel
from tests.factories.changefeed import TABLES


@pytest.fixture
async def inventory_engine(migration_engine: AsyncEngine) -> AsyncEngine:
    async with migration_engine.begin() as connection:
        await connection.run_sync(
            BaseModel.metadata.create_all, tables=list(TABLES), checkfirst=False
        )

    return migration_engine
