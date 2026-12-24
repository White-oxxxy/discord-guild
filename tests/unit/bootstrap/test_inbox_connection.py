from unittest.mock import patch

import pytest
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine

from src.bootstrap.config import Process
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.connection import InboxConnectionInitializer


@pytest.mark.parametrize("process", ["commands", "worker", "exporter", None])
async def test_only_commands_prepare_inbox_connections(
    process: Process | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")

    with patch.object(InboxConnectionInitializer, "connect") as connect:
        async with create_container(process=process) as app:
            engine = await app.get(AsyncEngine)
            pool = engine.pool

            assert await app.get(AsyncEngine) is engine
            assert event.contains(engine.sync_engine, "connect", connect) is (
                process == "commands"
            )
            connect.assert_not_called()

        assert engine.pool is not pool
