from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from dishka import AsyncContainer

from src.bootstrap.ioc.container import create_container
from tests.ioc.database import SessionContextProvider


@pytest.fixture
def config_path(tmp_path: Path) -> Path:
    path = tmp_path / "config.toml"
    path.touch()

    return path


@pytest.fixture
async def container(
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[AsyncContainer]:
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    app = create_container(SessionContextProvider())

    try:
        yield app
    finally:
        await app.close()
