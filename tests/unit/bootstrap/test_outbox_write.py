from pathlib import Path

import pytest

from src.bootstrap.config import Process, load_process_config
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.inbox_outbox.config.settings import OutboxWriteSettings
from src.infra.adapters.inbox_outbox.writing.writer import OutboxBatchWriter
from src.infra.exception import ConfigError


@pytest.mark.parametrize("path", ["config/config.toml", "config/docker.toml"])
@pytest.mark.parametrize("process", ["worker", "commands"])
def test_writer_defaults(process: Process, path: str) -> None:
    config = load_process_config(process, path)

    assert config.outbox is not None
    assert config.outbox.write == OutboxWriteSettings(
        enabled=False, max_rows=128, max_payload_bytes=1048576
    )


@pytest.mark.parametrize("process", ["worker", "commands"])
def test_missing_writer_config(process: Process, config_path: Path) -> None:
    document = Path("config/config.toml").read_text()
    config_path.write_text(document.replace("[outbox.write]", "[unused.write]"))

    with pytest.raises(ConfigError, match="Missing configuration section outbox"):
        load_process_config(process, config_path)


@pytest.mark.parametrize("process", ["consumer", "outbox"])
async def test_transport_ignores_writer_config(
    process: Process, config_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    document = Path("config/config.toml").read_text()
    config_path.write_text(document.replace("[outbox.write]", "[unused.write]"))
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    async with create_container(process=process) as app:
        assert await app.get(OutboxBatchWriter | None) is None
