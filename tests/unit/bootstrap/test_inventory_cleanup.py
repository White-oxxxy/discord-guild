import json
from pathlib import Path
from time import time_ns
from unittest.mock import patch

import pytest

from src.bootstrap.archive import main
from src.bootstrap.config import Config
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.archive.inventory.local.cleanup import InventoryCleanup
from tests.factories.inventory_limits.staging import STAGING_CUT, abandoned_inventory

CLOCK = "src.infra.adapters.archive.inventory.local.cleanup.time_ns"


async def test_local_cleanup_process_needs_only_inventory_settings(
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path.write_text("[inventory]\nstaging_retention_seconds = 42\n")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    with (
        patch("src.infra.adapters.s3.factory.get_session") as client,
        patch("src.infra.db.factory.CockroachEngineFactory.create") as engine,
    ):
        async with create_container(process="archive_cleanup") as app:
            config = await app.get(Config)
            cleanup = await app.get(InventoryCleanup)

            assert config.inventory is not None
            assert config.inventory.staging_retention_seconds == 42
            assert (
                config.cockroach is config.kafka is config.s3 is config.archive is None
            )
            assert cleanup is await app.get(InventoryCleanup)

    client.assert_not_called()
    engine.assert_not_called()


def test_cleanup_requires_explicit_apply_and_rechecks_retention(
    config_path: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path.write_text("[inventory]\nstaging_retention_seconds = 60\n")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    root = abandoned_inventory(tmp_path)
    command = ["cleanup", str(tmp_path)]

    with patch(CLOCK, return_value=time_ns() + 120_000_000_000):
        assert main(command) == 0
        entry, total = map(json.loads, capsys.readouterr().out.splitlines())
        assert entry == {
            "status": "eligible",
            "directory": root.name,
            "cut": str(STAGING_CUT),
        }
        assert total == {"apply": False, "counts": {"eligible": 1}}
        assert root.exists()

        config_path.write_text("[inventory]\nstaging_retention_seconds = 300\n")
        assert main([*command, "--apply"]) == 0
        assert '"recent"' in capsys.readouterr().out
        assert root.exists()

        config_path.write_text("[inventory]\nstaging_retention_seconds = 60\n")
        assert main([*command, "--apply"]) == 0
        entry, total = map(json.loads, capsys.readouterr().out.splitlines())
        assert entry["status"] == "removed"
        assert total == {"apply": True, "counts": {"removed": 1}}
        assert not root.exists()


def test_cleanup_never_accepts_an_abbreviated_apply(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as failure:
        main(["cleanup", str(tmp_path), "--app"])

    assert failure.value.code == 2
    assert "--app" in capsys.readouterr().err


def test_cleanup_rejects_a_symlink_as_scan_root(
    config_path: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path.write_text("[inventory]\n")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    directory = tmp_path / "private-directory"
    directory.mkdir()
    root = abandoned_inventory(directory)
    alias = tmp_path / "private-alias"
    alias.symlink_to(directory, target_is_directory=True)

    assert main(["cleanup", str(alias), "--apply"]) == 1
    captured = capsys.readouterr()

    assert not captured.out
    assert "InventoryCleanupException" in captured.err
    assert "private" not in captured.err
    assert root.exists()


def test_cleanup_failure_is_reported_without_revealing_the_path(
    config_path: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path.write_text("[inventory]\nstaging_retention_seconds = 60\n")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    root = abandoned_inventory(tmp_path)

    with (
        patch(CLOCK, return_value=time_ns() + 120_000_000_000),
        patch(
            "src.infra.adapters.archive.inventory.local.cleanup._remove",
            side_effect=PermissionError("private-path"),
        ),
    ):
        assert main(["cleanup", str(tmp_path), "--apply"]) == 1

    captured = capsys.readouterr()
    assert "private" not in captured.out + captured.err
    assert json.loads(captured.out.splitlines()[-1])["counts"] == {"failed": 1}
    assert root.exists()
