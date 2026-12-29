from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from msgspec import json

from src.infra.adapters.archive.inventory.checkpoint import (
    InventoryCheckpoint,
    decode_checkpoint,
    inventory_directory,
    inventory_scope,
)
from src.infra.adapters.archive.inventory.files import file_operation
from src.infra.adapters.archive.inventory.planning.exception import (
    InventoryPlanRejectedException,
)
from src.infra.adapters.archive.inventory.planning.models import (
    ArchiveLocation,
    InventoryBinding,
    LegacyInventory,
    PinnedFile,
)
from src.infra.adapters.archive.inventory.receipt import (
    InventoryBaseline,
    InventoryReceipt,
)
from src.infra.adapters.archive.inventory.validator import InventoryCheckpointValidator
from src.infra.adapters.archive.settings import ArchiveSettings
from src.infra.adapters.s3.adapter import S3ObjectStorageAdapter


def scope_of(location: ArchiveLocation) -> str:
    return inventory_scope(
        location.bucket, location.checkpoint_bucket, location.checkpoint_key
    )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryPlanStorage:
    _storage: S3ObjectStorageAdapter
    _settings: ArchiveSettings

    async def verify(self, binding: InventoryBinding) -> None:
        target = binding.target

        if self._storage.endpoint != target.endpoint:
            raise InventoryPlanRejectedException(reason="storage endpoint")

        locations = {target}

        if binding.previous is not None:
            locations.add(binding.previous.location)

        for location in locations:
            for bucket in {location.bucket, location.checkpoint_bucket}:
                if not await self._storage.versioning_enabled(bucket, location.owner):
                    raise InventoryPlanRejectedException(reason="bucket versioning")

        for bucket, prefix in (
            (target.checkpoint_bucket, f"archives/{binding.archive_id}/"),
            (target.bucket, f"inventory/v1/{scope_of(target)}/"),
        ):
            if not await self._storage.unused_prefix(bucket, target.owner, prefix):
                raise InventoryPlanRejectedException(reason="target history")

    async def checkpoint(
        self, previous: LegacyInventory, *, current: bool
    ) -> InventoryCheckpoint:
        location = previous.location
        document = bytearray()

        async with self._storage.open_object(
            location.checkpoint_bucket,
            location.checkpoint_key,
            None if current else previous.version_id,
            owner=location.owner,
            max_bytes=self._settings.max_checkpoint_bytes,
            chunk_size=self._settings.chunk_size,
        ) as source:
            if source.version_id != previous.version_id or source.etag != previous.etag:
                raise InventoryPlanRejectedException(reason="checkpoint changed")

            async for chunk in source.chunks:
                document.extend(chunk)

        if sha256(document).hexdigest() != previous.digest:
            raise InventoryPlanRejectedException(reason="checkpoint digest")

        checkpoint = decode_checkpoint(document)
        InventoryCheckpointValidator.validate(checkpoint, scope_of(location))

        if (
            checkpoint.format_version not in (1, 2, 3, 4)
            or checkpoint.scope is None
            or checkpoint.generation != previous.generation
            or checkpoint.heads != previous.heads.digest
            or checkpoint.blocks != previous.blocks.digest
        ):
            raise InventoryPlanRejectedException(reason="legacy checkpoint")

        return checkpoint

    async def baseline(
        self,
        directory: Path,
        previous: LegacyInventory,
        checkpoint: InventoryCheckpoint,
    ) -> InventoryBaseline:
        prefix = inventory_directory(checkpoint)

        for part, pin in (("heads", previous.heads), ("blocks", previous.blocks)):
            await self._download(
                previous.location, f"{prefix}/{part}", pin, directory / part
            )

        receipt = InventoryReceipt(
            cut=checkpoint.cut,
            size=checkpoint.size,
            layout_revision=checkpoint.layout_revision,
            heads=checkpoint.heads,
            blocks=checkpoint.blocks,
            heads_bytes=previous.heads.size,
            blocks_bytes=previous.blocks.size,
        )
        path = directory / "previous.json"
        path.write_bytes(json.encode(receipt))

        return InventoryBaseline(directory=directory, receipt_path=path)

    async def _download(
        self, location: ArchiveLocation, key: str, pin: PinnedFile, path: Path
    ) -> None:
        size = 0

        async with self._storage.open_object(
            location.bucket,
            key,
            pin.version_id,
            owner=location.owner,
            max_bytes=pin.size or 1,
            chunk_size=self._settings.chunk_size,
        ) as source:
            with path.open("xb") as output:
                async for chunk in source.chunks:
                    size += await file_operation(output.write, chunk)

        if size != pin.size:
            raise InventoryPlanRejectedException(reason="legacy file size")
