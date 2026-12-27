from pathlib import Path
from urllib.parse import urlsplit

import pytest


@pytest.fixture
def archive_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test-archive-reader")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test-archive-secret")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")


@pytest.fixture
def archive_config(
    archive_credentials: None,
    inventory_archive: tuple[str, str],
    moto_endpoint: str,
    tmp_path: Path,
) -> Path:
    endpoint, checkpoint = inventory_archive
    bucket = urlsplit(endpoint).path.strip("/")
    receipts, key = urlsplit(checkpoint).path.lstrip("/").split("/", 1)

    config_path = tmp_path / "archive.toml"
    config_path.write_text(f"""
[logging]

[s3]
bucket = "{bucket}"
endpoint_url = "{moto_endpoint}"
region = "us-east-1"
total_max_attempts = 1

[archive]
checkpoint_bucket = "{receipts}"
checkpoint_key = "{key}"
chunk_size = 13
""")
    return config_path
