from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from types_aiobotocore_s3.client import S3Client

from src.infra.adapters.archive.inventory.planning.exception import (
    InventoryPlanRejectedException,
)
from src.infra.adapters.archive.inventory.planning.models import (
    ArchiveLocation,
    InventoryBinding,
    LegacyInventory,
    PinnedFile,
)
from src.infra.adapters.archive.inventory.planning.storage import InventoryPlanStorage
from src.infra.adapters.archive.inventory.planning.validator import (
    InventoryBindingValidator,
)
from src.infra.adapters.archive.settings import ArchiveSettings
from src.infra.adapters.s3.adapter import S3ObjectStorageAdapter
from tests.factories.archive import archive_checkpoint, s3_body
from tests.factories.inventory_builder import ORIGIN
from tests.factories.inventory_checkpoint import encode_checkpoint

ARCHIVE_ID = UUID(int=42)
TARGET = ArchiveLocation(
    endpoint="https://archive.example.org",
    owner="123456789012",
    bucket="data",
    checkpoint_bucket="receipts",
    checkpoint_key=f"archives/{ARCHIVE_ID}/latest.json",
)
SETTINGS = ArchiveSettings(
    checkpoint_bucket=TARGET.checkpoint_bucket, checkpoint_key=TARGET.checkpoint_key
)


def binding() -> InventoryBinding:
    return InventoryBinding(
        environment="test",
        release="2",
        archive_id=ARCHIVE_ID,
        origin=ORIGIN,
        schema_version="1",
        schema_digest="a" * 64,
        target=TARGET,
        expires_at=datetime.now(UTC) + timedelta(minutes=1),
    )


def legacy() -> LegacyInventory:
    checkpoint = replace(archive_checkpoint(), scope=None, last_full_cut=None)
    return LegacyInventory(
        location=replace(TARGET, checkpoint_key="legacy.json"),
        generation=checkpoint.generation,
        version_id="one",
        etag='"abc"',
        digest=sha256(encode_checkpoint(checkpoint)).hexdigest(),
        heads=PinnedFile(version_id="two", size=5, digest=checkpoint.heads),
        blocks=PinnedFile(version_id="three", size=6, digest=checkpoint.blocks),
    )


@pytest.mark.parametrize("version", ["", " ", "null"])
@pytest.mark.parametrize("part", ["root", "heads", "blocks"])
def test_missing_version_rejected(version: str, part: str) -> None:
    previous = legacy()

    match part:
        case "root":
            previous = replace(previous, version_id=version)
        case "heads":
            previous = replace(
                previous, heads=replace(previous.heads, version_id=version)
            )
        case _:
            previous = replace(
                previous, blocks=replace(previous.blocks, version_id=version)
            )

    plan = replace(binding(), active_release="1", previous=previous)

    with pytest.raises(InventoryPlanRejectedException, match="missing object version"):
        InventoryBindingValidator.validate(plan, SETTINGS)


def test_invalid_source_or_active_release_prevents_initialization() -> None:
    current = binding()

    for invalid in (
        replace(current, expires_at=datetime.now(UTC)),
        replace(current, active_release="1"),
        replace(current, origin=replace(ORIGIN, database_id=0)),
        replace(current, schema_digest=""),
        replace(current, archive_id=UUID(int=1)),
        replace(current, previous=legacy()),
    ):
        with pytest.raises(InventoryPlanRejectedException):
            InventoryBindingValidator.validate(invalid, SETTINGS)


async def test_unscoped_legacy_checkpoint_is_diagnostic_only() -> None:
    client = AsyncMock(spec=S3Client)
    old = legacy()
    client.get_object.return_value = {
        "VersionId": old.version_id,
        "ETag": old.etag,
        "Body": s3_body(
            encode_checkpoint(
                replace(archive_checkpoint(), scope=None, last_full_cut=None)
            )
        ),
    }
    reader = InventoryPlanStorage(
        _storage=S3ObjectStorageAdapter(_client=client), _settings=SETTINGS
    )

    with pytest.raises(InventoryPlanRejectedException, match="legacy checkpoint"):
        await reader.checkpoint(old, current=False)

    client.get_object.assert_awaited_once_with(
        Bucket="receipts",
        Key="legacy.json",
        ExpectedBucketOwner=TARGET.owner,
        VersionId="one",
    )


@pytest.mark.parametrize(
    "extra",
    [
        {},
        {"IsTruncated": True},
        {"IsTruncated": False, "Versions": [{}]},
        {"IsTruncated": False, "DeleteMarkers": [{}]},
        {"IsTruncated": False, "Prefix": "other/"},
    ],
)
async def test_incomplete_or_occupied_prefix_is_not_available(
    extra: dict[str, object],
) -> None:
    client = AsyncMock(spec=S3Client)
    client.list_object_versions.return_value = {
        "Name": "data",
        "Prefix": "inventory/",
        **extra,
    }
    storage = S3ObjectStorageAdapter(_client=client)

    assert not await storage.unused_prefix("data", TARGET.owner, "inventory/")


@pytest.mark.parametrize("status", ["Suspended", None])
async def test_versioning_is_required(status: str | None) -> None:
    client = AsyncMock(spec=S3Client)
    client.meta = AsyncMock(endpoint_url=TARGET.endpoint)
    client.get_bucket_versioning.return_value = {"Status": status}
    reader = InventoryPlanStorage(
        _storage=S3ObjectStorageAdapter(_client=client), _settings=SETTINGS
    )

    with pytest.raises(InventoryPlanRejectedException, match="bucket versioning"):
        await reader.verify(binding())

    client.list_object_versions.assert_not_awaited()
