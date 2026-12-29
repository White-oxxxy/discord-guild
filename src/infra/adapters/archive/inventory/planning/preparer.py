import asyncio
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid7

from msgspec import json

from src.infra.adapters.archive.exception import InventoryTimeoutException
from src.infra.adapters.archive.inventory.builder import InventoryBuilder
from src.infra.adapters.archive.inventory.checkpoint import (
    CHECKPOINT_VERSION,
    InventoryCheckpoint,
)
from src.infra.adapters.archive.inventory.exception import InventoryFileException
from src.infra.adapters.archive.inventory.planning.exception import (
    InventoryPlanRejectedException,
)
from src.infra.adapters.archive.inventory.planning.models import (
    InventoryBinding,
    InventoryPlan,
)
from src.infra.adapters.archive.inventory.planning.storage import (
    InventoryPlanStorage,
    scope_of,
)
from src.infra.adapters.archive.inventory.planning.validator import (
    InventoryBindingValidator,
)
from src.infra.adapters.archive.inventory.receipt import InventoryReceipt
from src.infra.adapters.archive.inventory.source import InventorySourceReader
from src.infra.adapters.archive.inventory.validator import (
    InventoryCheckpointValidator,
    InventoryReceiptValidator,
)
from src.infra.adapters.archive.settings import ArchiveSettings, InventorySettings
from src.infra.adapters.s3.adapter import S3ObjectStorageAdapter
from src.infra.adapters.s3.settings import S3Settings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryPlanPreparer:
    _source: InventorySourceReader
    _builder: InventoryBuilder
    _storage: S3ObjectStorageAdapter
    _s3: S3Settings
    _archive: ArchiveSettings
    _inventory: InventorySettings

    async def prepare(
        self, binding: InventoryBinding, workspace: Path
    ) -> InventoryPlan:
        InventoryBindingValidator.validate(binding, self._archive)

        if binding.target.bucket != self._s3.bucket:
            raise InventoryPlanRejectedException(reason="data bucket")

        storage = InventoryPlanStorage(_storage=self._storage, _settings=self._archive)
        timeout = self._inventory.timeout_seconds + self._archive.timeout_seconds

        try:
            async with asyncio.timeout(timeout):
                await storage.verify(binding)

                with TemporaryDirectory(dir=workspace) as directory:
                    receipt = await self._build(binding, storage, Path(directory))

                await storage.verify(binding)

                if binding.previous is not None:
                    await storage.checkpoint(binding.previous, current=True)

                if (
                    await self._source.schema_digest(binding.origin)
                    != binding.schema_digest
                ):
                    raise InventoryPlanRejectedException(reason="current schema")

        except TimeoutError:
            raise InventoryTimeoutException(part="plan") from None

        except OSError as error:
            raise InventoryFileException() from error

        InventoryBindingValidator.validate(binding, self._archive)

        return self._plan(binding, receipt)

    async def _build(
        self, binding: InventoryBinding, storage: InventoryPlanStorage, directory: Path
    ) -> InventoryReceipt:
        previous = binding.previous
        baseline = None
        checkpoint = None

        if previous is None:
            snapshot = await self._source.snapshot()

            if snapshot.origin != binding.origin:
                raise InventoryPlanRejectedException(reason="snapshot origin")

            cut = snapshot.cut

        else:
            checkpoint = await storage.checkpoint(previous, current=False)
            await storage.checkpoint(previous, current=True)
            cut = checkpoint.cut

            if checkpoint.size != self._inventory.block_size:
                raise InventoryPlanRejectedException(reason="block size")

            if (
                max(previous.heads.size, previous.blocks.size)
                > self._inventory.max_file_bytes
            ):
                raise InventoryPlanRejectedException(reason="file limit")

        if (
            await self._source.schema_digest(binding.origin, cut)
            != binding.schema_digest
        ):
            raise InventoryPlanRejectedException(reason="snapshot schema")

        if previous is not None and checkpoint is not None:
            baseline = await storage.baseline(directory, previous, checkpoint)

        receipt = await self._builder.build(
            directory / "result", cut=cut, previous=baseline
        )
        InventoryReceiptValidator.validate(receipt)

        if (
            receipt.origin != binding.origin
            or receipt.cut != cut
            or receipt.size != self._inventory.block_size
            or max(receipt.heads_bytes, receipt.blocks_bytes)
            > self._archive.max_file_bytes
        ):
            raise InventoryPlanRejectedException(reason="invalid result")

        return receipt

    def _plan(
        self, binding: InventoryBinding, receipt: InventoryReceipt
    ) -> InventoryPlan:
        scope = scope_of(binding.target)
        checkpoint = InventoryCheckpoint(
            format_version=CHECKPOINT_VERSION,
            generation=uuid7(),
            scope=scope,
            writer_id=uuid7(),
            heartbeat_id=uuid7(),
            cut=receipt.cut,
            origin=receipt.origin,
            size=receipt.size,
            layout_revision=receipt.layout_revision,
            heads=receipt.heads,
            blocks=receipt.blocks,
            stream_origins=receipt.stream_origins,
        )
        InventoryCheckpointValidator.validate(checkpoint, scope)
        document = json.encode(checkpoint)

        if len(document) > self._archive.max_checkpoint_bytes:
            raise InventoryPlanRejectedException(reason="checkpoint limit")

        return InventoryPlan(
            operation_id=uuid7(),
            binding=binding,
            receipt=receipt,
            checkpoint=checkpoint,
            checkpoint_bytes=document,
        )
