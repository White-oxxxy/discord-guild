from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid7

from sqlalchemy.ext.asyncio import AsyncEngine
from types_aiobotocore_s3.client import S3Client

from src.infra.adapters.archive.inventory.planning.models import (
    ArchiveLocation,
    InventoryBinding,
    LegacyInventory,
    PinnedFile,
)
from src.infra.adapters.archive.inventory.planning.preparer import InventoryPlanPreparer
from src.infra.adapters.archive.inventory.planning.storage import scope_of
from src.infra.adapters.archive.inventory.receipt import InventoryReceipt
from src.infra.adapters.archive.settings import ArchiveSettings, InventorySettings
from src.infra.adapters.s3.adapter import S3ObjectStorageAdapter
from src.infra.adapters.s3.factory import S3ClientFactory
from src.infra.adapters.s3.settings import S3Settings
from tests.factories.archive import archive_checkpoint
from tests.factories.block_history import append
from tests.factories.inventory_builder import inventory_builder
from tests.factories.inventory_checkpoint import encode_checkpoint, inventory_directory


async def upload_previous(
    client: S3Client,
    target: ArchiveLocation,
    version: int,
    directory: Path,
    receipt: InventoryReceipt,
) -> LegacyInventory:
    location = replace(target, checkpoint_key="latest.json")
    pointer = replace(
        archive_checkpoint(version),
        scope=scope_of(location),
        cut=receipt.cut,
        last_full_cut=None,
        size=receipt.size,
        layout_revision=version - 1,
        heads=receipt.heads,
        blocks=receipt.blocks,
    )
    files = {}

    for part in ("heads", "blocks"):
        content = (directory / part).read_bytes()
        result = await client.put_object(
            Bucket=location.bucket,
            Key=f"{inventory_directory(pointer)}/{part}",
            Body=content,
        )
        files[part] = PinnedFile(
            version_id=result["VersionId"],
            digest=sha256(content).hexdigest(),
            size=len(content),
        )

    document = encode_checkpoint(pointer)
    result = await client.put_object(
        Bucket=location.checkpoint_bucket, Key=location.checkpoint_key, Body=document
    )

    return LegacyInventory(
        location=location,
        generation=pointer.generation,
        version_id=result["VersionId"],
        etag=result["ETag"],
        digest=sha256(document).hexdigest(),
        heads=files["heads"],
        blocks=files["blocks"],
    )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class PlanScenario:
    client: S3Client
    preparer: InventoryPlanPreparer
    binding: InventoryBinding
    receipt: InventoryReceipt
    directory: Path


@asynccontextmanager
async def plan_scenario(
    inventory_engine: AsyncEngine,
    inventory_archive: tuple[str, str],
    moto_endpoint: str,
    tmp_path: Path,
    version: int,
) -> AsyncIterator[PlanScenario]:
    data, key = inventory_archive
    archive_id = uuid7()
    target = ArchiveLocation(
        endpoint=moto_endpoint,
        owner="123456789012",
        bucket=urlsplit(data).path.strip("/"),
        checkpoint_bucket=urlsplit(key).path.split("/")[1],
        checkpoint_key=f"archives/{archive_id}/latest.json",
    )
    s3 = S3Settings(
        bucket=target.bucket,
        endpoint_url=moto_endpoint,
        region="us-east-1",
        access_key_id="test",
        secret_access_key="test",
    )
    settings = InventorySettings()
    builder = inventory_builder(inventory_engine, settings)
    source = builder._source

    async with inventory_engine.begin() as connection:
        await append(connection, UUID(int=7), 1, 35, (("history", "1"),))

    directory = tmp_path / "source"
    receipt = await builder.build(directory)
    assert receipt.origin is not None

    async with S3ClientFactory(_settings=s3).create() as client:
        for bucket in (target.bucket, target.checkpoint_bucket):
            await client.put_bucket_versioning(
                Bucket=bucket, VersioningConfiguration={"Status": "Enabled"}
            )

        previous = (
            await upload_previous(client, target, version, directory, receipt)
            if version
            else None
        )
        binding = InventoryBinding(
            environment="test",
            release="next",
            archive_id=archive_id,
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
            origin=receipt.origin,
            schema_version="1",
            schema_digest=await source.schema_digest(receipt.origin),
            target=target,
            active_release="legacy" if previous else None,
            previous=previous,
        )
        preparer = InventoryPlanPreparer(
            _source=source,
            _builder=builder,
            _storage=S3ObjectStorageAdapter(_client=client),
            _s3=s3,
            _archive=ArchiveSettings(
                checkpoint_bucket=target.checkpoint_bucket,
                checkpoint_key=target.checkpoint_key,
            ),
            _inventory=settings,
        )
        yield PlanScenario(
            client=client,
            preparer=preparer,
            binding=binding,
            receipt=receipt,
            directory=directory,
        )
