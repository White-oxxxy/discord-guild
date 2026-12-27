from pathlib import Path
from unittest.mock import patch

import pytest
from botocore.exceptions import ClientError
from types_aiobotocore_s3.client import S3Client

from src.bootstrap.archive import inspect_inventory, main
from src.bootstrap.config import Config, Process, load_process_config
from src.bootstrap.ioc.container import create_container
from src.infra.adapters.archive.exception import ArchiveConfigurationException
from src.infra.adapters.archive.inventory.reader import InventoryReader
from src.infra.adapters.archive.inventory.validator import InventoryCheckpointValidator
from src.infra.adapters.archive.settings import ArchiveSettings
from src.infra.adapters.s3.adapter import S3ObjectStorageAdapter
from src.infra.adapters.s3.exception import (
    S3AccessDeniedException,
    S3ConfigurationException,
)
from src.infra.exception import ConfigError
from tests.factories.archive import (
    BLOCKS,
    HEADS,
    archive_checkpoint,
    s3_body,
    s3_client,
)
from tests.factories.inventory_checkpoint import encode_checkpoint

pytestmark = pytest.mark.usefixtures("archive_credentials")


@pytest.mark.parametrize("path", ["config/config.toml", "config/docker.toml"])
def test_scoped_archive_config(path: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_SESSION_TOKEN", "test-archive-token")

    config = load_process_config("archive", path)

    assert config.cockroach is config.kafka is config.schema_registry is None
    assert config.taskiq is config.worker is config.inbox is None
    assert config.archive == ArchiveSettings(
        checkpoint_bucket="guild-receipts",
        checkpoint_key="latest.json",
    )
    assert config.s3 is not None
    assert config.s3.bucket == "guild-inventory"
    assert config.s3.access_key_id == "test-archive-reader"
    assert config.s3.secret_access_key == "test-archive-secret"
    assert config.s3.session_token == "test-archive-token"
    assert "test-archive-" not in repr(config)


@pytest.mark.parametrize(
    "process", ["commands", "consumer", "outbox", "scheduler", "worker", "exporter"]
)
async def test_other_processes_start_without_archive_config(
    process: Process,
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    document = Path("config/config.toml").read_text()
    logging, _, rest = document.partition("[s3]")
    config_path.write_text(logging + "[cockroach]" + rest.partition("[cockroach]")[2])
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")

    async with create_container(process=process) as app:
        config = await app.get(Config)

    assert config.s3 is config.archive is None


async def test_archive_container_lifetime(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "test-archive-token")

    with patch("src.infra.adapters.s3.factory.get_session") as session:
        create = session.return_value.create_client
        client = create.return_value.__aenter__.return_value

        async with create_container(process="archive") as app:
            assert (await app.get(Config)).cockroach is None
            create.assert_not_called()

            async with app() as request:
                first = await request.get(InventoryReader)
                validator = await request.get(InventoryCheckpointValidator)
                storage = await request.get(S3ObjectStorageAdapter)

                assert first is await request.get(InventoryReader)
                assert await request.get(S3Client) is client

            async with app() as request:
                assert first is not await request.get(InventoryReader)
                assert validator is await request.get(InventoryCheckpointValidator)
                assert storage is await request.get(S3ObjectStorageAdapter)

            create.assert_called_once()
            options = create.call_args.kwargs
            assert options["aws_access_key_id"] == "test-archive-reader"
            assert options["aws_secret_access_key"] == "test-archive-secret"
            assert options["aws_session_token"] == "test-archive-token"
            assert options["config"].connect_timeout == 3
            assert options["config"].read_timeout == 15
            assert options["config"].retries == {
                "mode": "standard",
                "total_max_attempts": 3,
            }
            create.return_value.__aexit__.assert_not_awaited()

        create.return_value.__aexit__.assert_awaited_once()


@pytest.mark.parametrize(
    ("before", "after", "error"),
    [
        ("guild-inventory", "../another", S3ConfigurationException),
        ("us-east-1", " ", S3ConfigurationException),
        ("127.0.0.1:5000", "127.0.0.1:70000", S3ConfigurationException),
        ("127.0.0.1:5000", "test-archive-secret@127.0.0.1", S3ConfigurationException),
        (
            "127.0.0.1:5000",
            "example.com/private?key=test-archive-secret",
            S3ConfigurationException,
        ),
        ("total_max_attempts = 3", "total_max_attempts = 0", S3ConfigurationException),
        (
            "connect_timeout_seconds = 3",
            "connect_timeout_seconds = 0",
            S3ConfigurationException,
        ),
        (
            "read_timeout_seconds = 15",
            "read_timeout_seconds = -1",
            S3ConfigurationException,
        ),
        ("guild-receipts", "bucket/other", ArchiveConfigurationException),
        ("latest.json", "other/../latest.json", ArchiveConfigurationException),
        ("latest.json", "https://another", ArchiveConfigurationException),
        ("chunk_size = 65536", "chunk_size = 0", ArchiveConfigurationException),
        (
            "max_file_bytes = 1073741824",
            "max_file_bytes = 0",
            ArchiveConfigurationException,
        ),
        (
            "max_checkpoint_bytes = 65536",
            "max_checkpoint_bytes = 1048577",
            ArchiveConfigurationException,
        ),
        ("timeout_seconds = 120", "timeout_seconds = 0", ArchiveConfigurationException),
        ("[s3]", '[s3]\nsecret_access_key = "test-archive-secret"', ConfigError),
    ],
)
async def test_archive_validates_before_connecting(
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    before: str,
    after: str,
    error: type[Exception],
) -> None:
    document = Path("config/config.toml").read_text()
    config_path.write_text(document.replace(before, after))
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    with (
        patch("src.infra.adapters.s3.factory.get_session") as session,
        pytest.raises(error) as failure,
    ):
        await inspect_inventory()

    session.assert_not_called()
    assert "test-archive-secret" not in str(failure.value)


@pytest.mark.parametrize("missing", ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"])
def test_archive_rejects_partial_credentials(
    monkeypatch: pytest.MonkeyPatch,
    missing: str,
) -> None:
    monkeypatch.delenv(missing)

    with pytest.raises(S3ConfigurationException):
        load_process_config("archive", "config/config.toml")


async def test_missing_credentials_never_start_sdk_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")

    with (
        patch("src.infra.adapters.s3.factory.get_session") as session,
        pytest.raises(S3AccessDeniedException),
    ):
        await inspect_inventory()

    session.assert_not_called()


def test_invalid_config_and_sdk_startup_do_not_leak_details(
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    assert main() == 1
    assert capsys.readouterr().err == "Invalid archive configuration\n"

    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    with patch("src.infra.adapters.s3.factory.get_session") as session:
        context = session.return_value.create_client.return_value
        context.__aenter__.side_effect = ValueError("test-archive-secret")

        assert main() == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "S3ConfigurationException" in captured.err
    assert "test-archive-secret" not in captured.err


def test_failed_inspection_closes_client_and_reports_only_error_kind(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    client = s3_client()
    client.get_object.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "test-archive-secret"}},
        "GetObject",
    )

    with patch("src.infra.adapters.s3.factory.get_session") as session:
        context = session.return_value.create_client.return_value
        context.__aenter__.return_value = client

        assert main() == 1

    context.__aexit__.assert_awaited_once()
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "checkpoint" in captured.err
    assert "S3AccessDeniedException" in captured.err
    assert "test-archive-" not in captured.err
    assert "Traceback" not in captured.err


def test_inspection_reports_unavailable_stdout_after_closing_the_client(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("CONFIG_PATH", "config/config.toml")
    checkpoint = s3_body(encode_checkpoint(archive_checkpoint()))
    client = s3_client(checkpoint, s3_body(HEADS), s3_body(BLOCKS))

    with (
        patch("src.infra.adapters.s3.factory.get_session") as session,
        patch("sys.stdout", None),
    ):
        context = session.return_value.create_client.return_value
        context.__aenter__.return_value = client

        assert main(["inspect"]) == 1

    context.__aexit__.assert_awaited_once()
    assert capsys.readouterr().err == "Cannot write inventory report to stdout\n"
