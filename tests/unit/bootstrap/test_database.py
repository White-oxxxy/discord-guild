from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.ioc.container import create_container


async def test_database_lifetime(
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path.write_text("""
[cockroach]
host = "database"
database = "guild"
user = "app"
expire_on_commit = true
hide_parameters = false
""")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    async with create_container() as app:
        engine = await app.get(AsyncEngine)
        factory = await app.get(async_sessionmaker[AsyncSession])
        pool = engine.pool

        assert not engine.sync_engine.hide_parameters

        async with app() as request:
            session = await request.get(AsyncSession)

            assert session is await request.get(AsyncSession)
            assert session.bind is engine
            assert session.sync_session.expire_on_commit

            manager = await request.get(TransactionalManager)

            assert manager is await request.get(TransactionalManager)

            async with manager.transaction():
                assert session.in_transaction()

            assert not session.in_transaction()

        second: AsyncSession | None = None

        with pytest.raises(RuntimeError, match="request failed"):
            async with app() as request:
                second = await request.get(AsyncSession)

                assert second is not session
                assert second.bind is engine
                assert await request.get(TransactionalManager) is not manager
                assert await request.get(async_sessionmaker[AsyncSession]) is factory

                await second.begin()
                raise RuntimeError("request failed")

        assert second is not None
        assert not second.in_transaction()
        assert engine.pool is pool

    assert engine.pool is not pool
