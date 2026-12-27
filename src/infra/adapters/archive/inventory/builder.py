import asyncio
import os
from contextlib import ExitStack
from dataclasses import dataclass
from decimal import Decimal
from errno import EDQUOT, ENOSPC
from pathlib import Path

from msgspec import json

from src.infra.adapters.archive.inventory.baseline import open_baseline
from src.infra.adapters.archive.inventory.blocks import InventoryBlocks
from src.infra.adapters.archive.inventory.comparison import InventoryStreamOrigins
from src.infra.adapters.archive.inventory.exception import (
    InvalidInventoryCutException,
    InventoryBuildTimeoutException,
    InventoryDestinationExistsException,
    InventoryDiskFullException,
    InventoryFileException,
    InventoryLimitExceededException,
)
from src.infra.adapters.archive.inventory.files import InventoryFile, file_operation
from src.infra.adapters.archive.inventory.local.staging import InventoryStaging
from src.infra.adapters.archive.inventory.origin import InventorySnapshot
from src.infra.adapters.archive.inventory.receipt import (
    RECEIPT_VERSION,
    InventoryBaseline,
    InventoryReceipt,
    layout_revision,
)
from src.infra.adapters.archive.inventory.source import InventorySourceReader
from src.infra.adapters.archive.inventory.validator import (
    InventoryReceiptValidator,
    valid_cut,
)
from src.infra.adapters.archive.settings import InventorySettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryBuilder:
    _source: InventorySourceReader
    _blocks: InventoryBlocks
    _settings: InventorySettings

    async def build(
        self,
        destination: Path,
        *,
        cut: Decimal | None = None,
        previous: InventoryBaseline | None = None,
    ) -> InventoryReceipt:
        if cut is not None and not valid_cut(cut):
            raise InvalidInventoryCutException()

        try:
            with ExitStack() as stack:
                async with asyncio.timeout(self._settings.timeout_seconds):
                    if destination.exists(follow_symlinks=False):
                        raise InventoryDestinationExistsException()

                    snapshot = await self._source.snapshot(cut)
                    staging = InventoryStaging.open(destination.parent, stack)
                    await file_operation(staging.prepare, snapshot.cut)

                    receipt = await self._write(staging.pending, snapshot, previous)
                    InventoryReceiptValidator.validate_result(receipt)

                    document = json.encode(receipt) + b"\n"
                    if len(document) > self._settings.max_receipt_bytes:
                        raise InventoryLimitExceededException(part="receipt")

                    await file_operation(staging.seal, document)
                    await self._source.confirm(snapshot)

                await file_operation(staging.publish, destination)

        except TimeoutError:
            raise InventoryBuildTimeoutException() from None

        except OSError as error:
            if error.errno in (ENOSPC, EDQUOT):
                raise InventoryDiskFullException() from error

            raise InventoryFileException() from error

        return receipt

    async def _write(
        self,
        directory: Path,
        snapshot: InventorySnapshot,
        previous: InventoryBaseline | None,
    ) -> InventoryReceipt:
        with (
            ExitStack() as stack,
            (directory / "heads").open("xb", buffering=0) as head_file,
            (directory / "blocks").open("xb", buffering=0) as block_file,
        ):
            heads = InventoryFile(head_file, "heads", self._settings)
            blocks = InventoryFile(block_file, "blocks", self._settings)
            origins = InventoryStreamOrigins()
            version = None
            comparison = None

            if previous is not None:
                version, comparison = await open_baseline(
                    previous, snapshot, self._settings, stack
                )

            async for part, record in self._blocks.records(
                snapshot, origins, comparison
            ):
                output = heads if part == "heads" else blocks
                await output.append(record)

            await heads.flush()
            await blocks.flush()

            await file_operation(os.fsync, head_file.fileno())
            await file_operation(os.fsync, block_file.fileno())

        size = self._settings.block_size

        return InventoryReceipt(
            format_version=RECEIPT_VERSION,
            origin=snapshot.origin,
            cut=snapshot.cut,
            size=size,
            layout_revision=layout_revision(size, version),
            heads=heads.hexdigest(),
            blocks=blocks.hexdigest(),
            stream_origins=origins.verified_digest(version),
            heads_bytes=heads.size_bytes,
            blocks_bytes=blocks.size_bytes,
            compared_to=version,
        )
