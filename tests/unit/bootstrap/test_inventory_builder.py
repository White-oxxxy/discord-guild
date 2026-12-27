from errno import ENOSPC
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from src.bootstrap.archive import main
from src.bootstrap.config import Config, load_process_config
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.archive.exception import ArchiveConfigurationException
from src.infra.adapters.archive.inventory.builder import InventoryBuilder
from src.infra.adapters.archive.inventory.source import InventorySourceReader
from src.infra.adapters.archive.settings import InventorySettings
from src.infra.adapters.s3.settings import S3Settings
from src.infra.exception import ConfigError
from tests.factories.inventory_builder import inventory_source, source_builder


@pytest.mark.parametrize("path", ["config/config.toml", "config/docker.toml"])
def test_inventory_build_reads_only_database_and_inventory_settings(path: str) -> None:
    config = load_process_config("archive_build", path)

    assert config.cockroach is not None
    assert config.inventory == InventorySettings()
    assert config.s3 is config.archive is None
    assert config.kafka is config.schema_registry is config.taskiq is None
    assert load_process_config("archive", path).inventory is None
    assert load_process_config("commands", path).inventory is None


async def test_local_inventory_process_and_resource_lifetime(
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path.write_text("""
[logging]
[cockroach]
host = "127.0.0.1"
database = "guild"
user = "reader"
[inventory]
page_size = 12
""")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "unrelated")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)

    with (
        patch("src.infra.adapters.s3.factory.get_session") as sdk,
        patch("src.infra.db.factory.CockroachEngineFactory.create") as create,
    ):
        engine = create.return_value = MagicMock(spec=AsyncEngine)

        async with create_container(process="archive_build") as app:
            assert (await app.get(Config)).s3 is None
            assert await app.get(InventorySettings) == InventorySettings(page_size=12)

            with pytest.raises(ConfigError, match="s3"):
                await app.get(S3Settings)

            async with app() as request:
                first = await request.get(InventoryBuilder)
                source = await request.get(InventorySourceReader)
                assert first is await request.get(InventoryBuilder)

            async with app() as request:
                assert source is await request.get(InventorySourceReader)
                assert first is not await request.get(InventoryBuilder)

        sdk.assert_not_called()
        create.assert_called_once()
        engine.dispose.assert_awaited_once()


@pytest.mark.parametrize(
    "setting",
    [
        "page_size = 0",
        "page_size = 1025",
        "page_growth_factor = 1",
        "staging_retention_seconds = 0",
        "block_size = -1",
        "buffer_bytes = 0",
        "buffer_bytes = 1048577",
        "max_page_bytes = 67108865",
        "max_receipt_bytes = 0",
        "max_receipt_bytes = 1048577",
        "max_file_bytes = 0",
        "timeout_seconds = -1",
    ],
)
def test_invalid_build_limits_before_connection(
    config_path: Path,
    setting: str,
) -> None:
    config_path.write_text(f"""
[logging]
[cockroach]
host = "127.0.0.1"
database = "guild"
user = "reader"
[inventory]
{setting}
""")

    with pytest.raises(ArchiveConfigurationException):
        load_process_config("archive_build", config_path)


@pytest.mark.parametrize("cut", ["NaN", "1e10", "0", "1.00000000001", "1; SELECT 1"])
def test_cli_rejects_invalid_timestamp_without_connecting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    cut: str,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    target = tmp_path / "output"

    with patch(
        "src.infra.adapters.archive.inventory.source.InventorySourceReader.rows"
    ) as read:
        assert main(["build", str(target), "--cut", cut]) == 1

    read.assert_not_called()
    captured = capsys.readouterr()
    assert not captured.out
    assert "InvalidInventoryCutException" in captured.err
    assert "Traceback" not in captured.err
    assert not target.exists()


@pytest.mark.parametrize("operation", ["write", "flush"])
def test_cli_reports_failed_receipt_after_creating_files(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    operation: str,
) -> None:
    target = tmp_path / "private-directory"
    builder = source_builder(inventory_source(), InventorySettings())

    with (
        patch("src.bootstrap.archive.build_inventory", builder.build),
        patch("sys.stdout") as output,
    ):
        output.write.side_effect = len
        getattr(output, operation).side_effect = OSError(ENOSPC, "private-path")

        assert main(["build", str(target)]) == 1

    output.write.assert_called_once()
    output.close.assert_not_called()
    assert (target / "heads").read_bytes()
    assert (target / "blocks").read_bytes()
    assert (target / "receipt.json").read_text() == output.write.call_args.args[0]

    captured = capsys.readouterr()
    assert not captured.out
    assert captured.err == "Inventory files created. Cannot write receipt to stdout\n"


def test_cli_rejects_a_short_receipt_write(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    builder = source_builder(inventory_source(), InventorySettings())

    with (
        patch("src.bootstrap.archive.build_inventory", builder.build),
        patch("sys.stdout") as output,
    ):
        output.write.return_value = 1

        assert main(["build", str(tmp_path / "inventory")]) == 1

    output.write.assert_called_once()
    assert "Cannot write receipt" in capsys.readouterr().err
