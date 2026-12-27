from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from httpx2 import AsyncClient, Response, TransportError
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.factories.inventory_checkpoint import (
    Checkpoint,
    InvalidCheckpoint,
    encode_checkpoint,
    match_checkpoint,
    read_checkpoint,
    require_writer,
    same_generation,
    valid_cut,
)
from tests.factories.inventory_pages import ProgressHook, ScannedHeads, scan_heads
from tests.factories.paged_inventory import export_inventory
from tests.factories.s3_inventory import (
    VerifiedFiles,
    full_comparison,
    local_receipt,
    matches_inventory,
    publish,
    read_files,
)


class RefreshStatus(StrEnum):
    CURRENT = "current"
    ADVANCED = "advanced"
    PUBLISHED = "published"


@dataclass(
    slots=True,
    kw_only=True,
)
class InventoryRefresher:
    engine: AsyncEngine
    client: AsyncClient
    checkpoint: str
    writer_id: UUID | None = None
    on_progress: ProgressHook | None = None
    _verified: VerifiedFiles | None = field(default=None, init=False)

    async def refresh(
        self,
        cut: Decimal,
        *,
        page_size: int = 64,
        block_size: int | None = None,
        rebuild: bool = False,
    ) -> RefreshStatus:
        if not valid_cut(cut) or type(page_size) is not int or page_size <= 0:
            raise InvalidCheckpoint("Invalid inventory scan")

        if block_size is not None and (type(block_size) is not int or block_size <= 0):
            raise InvalidCheckpoint("Invalid block size")

        pointer, response = await read_checkpoint(self.client, self.checkpoint)
        require_writer(pointer, self.writer_id)

        if pointer.scope is None:
            raise InvalidCheckpoint("Legacy inventory")

        full = rebuild or (block_size is not None and block_size != pointer.size)
        if cut < pointer.cut or (cut == pointer.cut and full):
            raise InvalidCheckpoint("Expected a newer inventory cut")

        if cut == pointer.cut:
            return RefreshStatus.CURRENT

        previous = self._verified
        reusable = (
            previous is not None
            and not full
            and same_generation(previous.pointer, pointer)
        )
        pending = (
            scan_heads(self.engine, cut, page_size, self.on_progress)
            if reusable
            else nullcontext()
        )

        async with pending as scan:
            if scan is not None and scan.checksum == pointer.heads:
                verified = await read_files(self.client, pointer, previous=previous)
            else:
                verified = await self._compare(
                    pointer,
                    cut,
                    scan=scan,
                    page_size=page_size,
                    block_size=block_size,
                    rebuild=full,
                )

        if verified is None:
            self._verified = None
            return RefreshStatus.PUBLISHED

        await self._advance(pointer, response, cut, full=full)
        self._verified = verified
        return RefreshStatus.ADVANCED

    async def _compare(
        self,
        pointer: Checkpoint,
        cut: Decimal,
        *,
        scan: ScannedHeads | None,
        page_size: int,
        block_size: int | None,
        rebuild: bool,
    ) -> VerifiedFiles | None:
        with TemporaryDirectory() as folder:
            root = Path(folder)
            verified = await read_files(self.client, pointer, root)
            current = await export_inventory(
                self.engine,
                cut,
                root / "next",
                previous=local_receipt(pointer, root),
                page_size=page_size,
                block_size=block_size,
                rebuild=rebuild,
                scan=scan,
                on_progress=self.on_progress,
            )

            if matches_inventory(pointer, current):
                if rebuild and not full_comparison(current, pointer):
                    raise InvalidCheckpoint("Incomplete inventory verification")

                return verified

            await publish(
                self.client,
                current,
                self.checkpoint,
                baseline=pointer,
                writer_id=self.writer_id,
            )
            return None

    async def _advance(
        self, pointer: Checkpoint, response: Response, cut: Decimal, *, full: bool
    ) -> None:
        heartbeat = uuid4() if pointer.format_version == 4 else None
        if heartbeat is not None:
            current, response = await read_checkpoint(self.client, self.checkpoint)
            require_writer(current, self.writer_id)
            if current != replace(
                pointer,
                cleanup=current.cleanup,
                heartbeat_id=current.heartbeat_id,
            ):
                raise InvalidCheckpoint("Unexpected writer progress")

            pointer = current

        for attempt in range(4):
            updated = replace(
                pointer,
                cut=max(pointer.cut, cut),
                last_full_cut=cut if full else pointer.last_full_cut,
                heartbeat_id=heartbeat,
            )

            try:
                result = await self.client.put(
                    self.checkpoint,
                    headers=match_checkpoint(response),
                    content=encode_checkpoint(updated),
                )
            except TransportError as error:
                failure = error
            else:
                if result.status_code not in (409, 412):
                    result.raise_for_status()
                    return
                failure = None

            latest, response = await read_checkpoint(self.client, self.checkpoint)
            require_writer(latest, self.writer_id)
            if not same_generation(pointer, latest):
                raise InvalidCheckpoint("Inventory generation changed")

            if latest.cut < pointer.cut or (not full and latest.cut > cut):
                raise InvalidCheckpoint("Unexpected inventory cut")

            if not full and latest.cut == cut:
                return

            if (
                full
                and latest.last_full_cut is not None
                and latest.last_full_cut >= cut
            ):
                return

            if attempt == 3:
                raise InvalidCheckpoint(
                    "Inventory refresh retries exhausted"
                ) from failure

            pointer = latest
