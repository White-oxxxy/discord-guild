from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from decimal import Decimal
from enum import StrEnum
from typing import Self
from uuid import UUID

from httpx2 import AsyncClient
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.factories.inventory_checkpoint import (
    Checkpoint,
    InvalidCheckpoint,
    InventoryOwnershipLost,
    read_checkpoint,
    require_writer,
    valid_cut,
)
from tests.factories.inventory_ownership import assign_writer
from tests.factories.inventory_pages import ProgressHook
from tests.factories.inventory_refresh import InventoryRefresher

type CutReader = Callable[[Decimal], Awaitable[Decimal | None]]


class WriterStatus(StrEnum):
    IDLE = "idle"
    BUSY = "busy"
    WAITING_FOR_CUT = "waiting_for_cut"
    RECOVERED = "recovered"
    UPDATED = "updated"
    VERIFIED = "verified"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class WriterProgress:
    cut: Decimal
    last_full_cut: Decimal | None
    size: int


def progress(pointer: Checkpoint) -> WriterProgress:
    return WriterProgress(
        cut=pointer.cut,
        last_full_cut=pointer.last_full_cut,
        size=pointer.size,
    )


@dataclass(
    slots=True,
    kw_only=True,
)
class InventoryWriter:
    _worker: InventoryRefresher
    _committed: WriterProgress
    _target: Decimal
    _block_size: int
    _read_cut: CutReader | None = None
    _first: bool = field(default=True, init=False)
    _full_target: Decimal | None = field(default=None, init=False)
    _attempt: WriterProgress | None = field(default=None, init=False)
    _running: bool = field(default=False, init=False)
    _retired: bool = field(default=False, init=False)

    @classmethod
    async def start(
        cls,
        *,
        engine: AsyncEngine,
        client: AsyncClient,
        checkpoint: str,
        previous: UUID | None = None,
        block_size: int | None = None,
        read_cut: CutReader | None = None,
    ) -> Self:
        if block_size is not None and (type(block_size) is not int or block_size <= 0):
            raise InvalidCheckpoint("Invalid block size")

        pointer = await assign_writer(client, checkpoint, previous=previous)
        return cls.from_assignment(
            pointer,
            engine=engine,
            client=client,
            checkpoint=checkpoint,
            block_size=block_size,
            read_cut=read_cut,
        )

    @classmethod
    def from_assignment(
        cls,
        pointer: Checkpoint,
        *,
        engine: AsyncEngine,
        client: AsyncClient,
        checkpoint: str,
        read_cut: CutReader | None,
        on_progress: ProgressHook | None = None,
        block_size: int | None = None,
    ) -> Self:
        if pointer.writer_id is None:
            raise InvalidCheckpoint("Missing inventory writer")

        if pointer.format_version == 4 and (read_cut is None or on_progress is None):
            raise InvalidCheckpoint("Missing coordinated writer dependencies")

        size = pointer.size if block_size is None else block_size
        worker = InventoryRefresher(
            engine=engine,
            client=client,
            checkpoint=checkpoint,
            writer_id=pointer.writer_id,
            on_progress=on_progress,
        )

        return cls(
            _worker=worker,
            _committed=progress(pointer),
            _target=pointer.cut,
            _block_size=size,
            _read_cut=read_cut,
        )

    @property
    def writer_id(self) -> UUID:
        identity = self._worker.writer_id
        if identity is None:
            raise InvalidCheckpoint("Missing inventory writer")

        return identity

    def request(self, cut: Decimal, *, rebuild: bool = False) -> None:
        if self._retired:
            raise InventoryOwnershipLost("Inventory writer retired")

        if not valid_cut(cut):
            raise InvalidCheckpoint("Invalid inventory cut")

        self._target = max(self._target, cut)
        if rebuild and (self._full_target is None or cut > self._full_target):
            self._full_target = cut

    async def run_once(self) -> WriterStatus:
        if self._retired:
            raise InventoryOwnershipLost("Inventory writer retired")

        if self._running:
            return WriterStatus.BUSY

        self._running = True
        try:
            if self._attempt is not None and await self._recover():
                return WriterStatus.RECOVERED

            return await self._process()
        except InventoryOwnershipLost:
            self._retired = True
            raise
        finally:
            self._running = False

    async def _recover(self) -> bool:
        pointer, _ = await read_checkpoint(self._worker.client, self._worker.checkpoint)
        require_writer(pointer, self.writer_id)

        current = progress(pointer)
        if current == self._committed:
            self._attempt = None
            return False

        if current != self._attempt:
            raise InvalidCheckpoint("Unexpected writer progress")

        self._committed = current
        self._first = False
        self._attempt = None
        return True

    async def _process(self) -> WriterStatus:
        target = self._target
        if self._read_cut is not None:
            after = self._committed.cut
            ready = await self._read_cut(after)
            if ready is not None and (not valid_cut(ready) or ready <= after):
                raise InvalidCheckpoint("Expected a newer confirmed cut")

            target = after if ready is None else ready

        verified = self._committed.last_full_cut
        full = self._first or (
            self._full_target is not None
            and (verified is None or self._full_target > verified)
        )

        if target == self._committed.cut:
            return WriterStatus.WAITING_FOR_CUT if full else WriterStatus.IDLE

        self._attempt = WriterProgress(
            cut=target,
            last_full_cut=target if full else verified,
            size=self._block_size,
        )

        await self._worker.refresh(
            target,
            block_size=self._block_size,
            rebuild=full,
        )

        self._committed = self._attempt
        self._attempt = None
        self._first = False

        return WriterStatus.VERIFIED if full else WriterStatus.UPDATED
