from pathlib import Path

import pytest
from dishka import AsyncContainer

from src.bootstrap.config import Config
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.log.config import LoggingConfig
from src.infra.config_loader import load_config
from src.infra.db.factory import CockroachEngineFactory
from src.infra.db.settings import CockroachSettings
from src.infra.exception import ConfigError


@pytest.mark.parametrize("path", ["config/config.toml", "config/docker.toml"])
def test_logging_settings(path: str) -> None:
    config = load_config(Config, path=path)

    assert config.logging == LoggingConfig(level="INFO", format="json")


@pytest.mark.parametrize(
    ("path", "host", "port"),
    [
        ("config/config.toml", "127.0.0.1", 26258),
        ("config/docker.toml", "cockroach", 26257),
    ],
)
def test_cockroach_settings(
    path: str,
    host: str,
    port: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("COCKROACH_PASSWORD", raising=False)
    config = load_config(Config, path=path)

    assert config.cockroach == CockroachSettings(
        host=host,
        port=port,
        database="defaultdb",
        user="root",
    )


async def test_cockroach_password_from_environment(
    config_path: Path,
    container: AsyncContainer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path.write_text("""
[cockroach]
host = "database"
database = "guild"
user = "app"
""")
    monkeypatch.setenv("COCKROACH_PASSWORD", "private@:/db")

    config = await container.get(Config)
    settings = await container.get(CockroachSettings)
    factory = await container.get(CockroachEngineFactory)
    url = factory.create_url()

    assert settings is config.cockroach
    assert settings == load_config(CockroachSettings, "cockroach", config_path)
    assert url.drivername == "cockroachdb+asyncpg"
    assert url.host == "database"
    assert url.port == 26257
    assert url.database == "guild"
    assert url.username == "app"
    assert url.password == "private@:/db"
    assert "private" not in repr(config)
    assert "private" not in str(url)


async def test_missing_cockroach_settings(container: AsyncContainer) -> None:
    assert await container.get(LoggingConfig) == LoggingConfig()

    with pytest.raises(ConfigError, match="Missing configuration section cockroach"):
        await container.get(CockroachSettings)


async def test_container_config(
    config_path: Path,
    container: AsyncContainer,
) -> None:
    config_path.write_text('[logging]\nlevel = "DEBUG"')
    config = await container.get(Config)

    config_path.write_text('[logging]\nlevel = "ERROR"')
    settings = await container.get(LoggingConfig)

    assert settings is config.logging
    assert settings.level == "DEBUG"

    async with container() as request:
        assert await request.get(LoggingConfig) is settings


async def test_container_with_explicit_config(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", str(tmp_path / "missing.toml"))
    config = Config(logging=LoggingConfig(format="console"))

    async with create_container(config=config) as container:
        assert await container.get(Config) is config
        assert await container.get(LoggingConfig) is config.logging
