from dishka import AsyncContainer
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession


async def test_cockroach_connection(
    database_request: AsyncContainer,
    database_engine: AsyncEngine,
) -> None:
    session = await database_request.get(AsyncSession)
    database = await session.scalar(text("SELECT current_database()"))

    assert session.bind is database_engine
    assert database == database_engine.url.database
