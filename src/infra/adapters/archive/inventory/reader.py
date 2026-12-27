import asyncio
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
from typing import Literal
from uuid import UUID

from src.infra.adapters.archive.exception import (
    InventoryChecksumMismatchException,
    InventoryReadException,
    InventoryReferenceMismatchException,
    InventoryTimeoutException,
)
from src.infra.adapters.archive.inventory.checkpoint import (
    InventoryReference,
    decode_checkpoint,
    inventory_directory,
    inventory_scope,
)
from src.infra.adapters.archive.inventory.receipt import (
    InventoryReceipt,
    InventoryVersion,
)
from src.infra.adapters.archive.inventory.validator import (
    InventoryCheckpointValidator,
    InventoryReceiptValidator,
)
from src.infra.adapters.archive.settings import ArchiveSettings
from src.infra.adapters.s3.adapter import S3ObjectStorageAdapter
from src.infra.adapters.s3.exception import S3Exception


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryReport:
    generation: UUID
    format_version: int
    cut: Decimal
    last_full_cut: Decimal | None
    scope_verified: bool
    heads_bytes: int
    blocks_bytes: int
    files_verified: bool


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryReader:
    _storage: S3ObjectStorageAdapter
    _settings: ArchiveSettings
    _bucket: str
    _validator: InventoryCheckpointValidator

    async def inspect(self) -> InventoryReport:
        part = "checkpoint"

        try:
            async with asyncio.timeout(self._settings.timeout_seconds):
                reference = await self._read_checkpoint()
                checkpoint = reference.checkpoint
                directory = inventory_directory(checkpoint)

                part = "heads"
                heads = await self._verify_file(directory, "heads", checkpoint.heads)

                part = "blocks"
                blocks = await self._verify_file(directory, "blocks", checkpoint.blocks)

        except S3Exception as error:
            raise InventoryReadException(part=part, reason=error) from error

        except TimeoutError:
            raise InventoryTimeoutException(part=part) from None

        return InventoryReport(
            generation=checkpoint.generation,
            format_version=checkpoint.format_version,
            cut=checkpoint.cut,
            last_full_cut=checkpoint.last_full_cut,
            scope_verified=checkpoint.scope is not None,
            heads_bytes=heads,
            blocks_bytes=blocks,
            files_verified=True,
        )

    async def read_reference(self, previous: InventoryVersion) -> InventoryReference:
        try:
            async with asyncio.timeout(self._settings.timeout_seconds):
                reference = await self._read_checkpoint()

        except S3Exception as error:
            raise InventoryReadException(part="checkpoint", reason=error) from error

        except TimeoutError:
            raise InventoryTimeoutException(part="checkpoint") from None

        self._validator.validate_reference(reference, previous)

        return reference

    async def confirm_reference(
        self,
        reference: InventoryReference,
        result: InventoryReceipt,
    ) -> None:
        InventoryReceiptValidator.validate(result)

        if result.compared_to is None:
            raise InventoryReferenceMismatchException()

        current = await self.read_reference(result.compared_to)

        if current != reference:
            raise InventoryReferenceMismatchException()

    async def _read_checkpoint(self) -> InventoryReference:
        settings = self._settings
        document = bytearray()

        async with self._storage.open_object(
            settings.checkpoint_bucket,
            settings.checkpoint_key,
            max_bytes=settings.max_checkpoint_bytes,
            chunk_size=settings.chunk_size,
        ) as source:
            async for chunk in source.chunks:
                document.extend(chunk)

        checkpoint = decode_checkpoint(document)
        scope = inventory_scope(
            self._bucket,
            settings.checkpoint_bucket,
            settings.checkpoint_key,
        )
        self._validator.validate(checkpoint, scope)

        return InventoryReference(
            checkpoint=checkpoint,
            etag=source.etag,
            version_id=source.version_id,
        )

    async def _verify_file(
        self,
        directory: str,
        part: Literal["heads", "blocks"],
        expected: str,
    ) -> int:
        checksum = sha256()
        size = 0

        async with self._storage.open_object(
            self._bucket,
            f"{directory}/{part}",
            max_bytes=self._settings.max_file_bytes,
            chunk_size=self._settings.chunk_size,
        ) as source:
            async for chunk in source.chunks:
                checksum.update(chunk)
                size += len(chunk)

        if checksum.hexdigest() != expected:
            raise InventoryChecksumMismatchException(part=part)

        return size
