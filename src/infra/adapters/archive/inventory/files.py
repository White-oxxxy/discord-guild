import asyncio
from collections.abc import Callable
from hashlib import sha256
from typing import BinaryIO

from src.infra.adapters.archive.inventory.codec import InventoryPart
from src.infra.adapters.archive.inventory.exception import (
    InventoryFileException,
    InventoryLimitExceededException,
)
from src.infra.adapters.archive.settings import InventorySettings


async def file_operation[T, R](operation: Callable[[T], R], argument: T) -> R:
    task = asyncio.create_task(asyncio.to_thread(operation, argument))

    try:
        return await asyncio.shield(task)

    except asyncio.CancelledError:
        await asyncio.gather(task, return_exceptions=True)
        raise


class InventoryFile:
    def __init__(
        self,
        file: BinaryIO,
        part: InventoryPart,
        settings: InventorySettings,
    ) -> None:
        self._file = file
        self._part = part
        self._settings = settings
        self._buffer = bytearray()
        self._checksum = sha256()
        self.size_bytes = 0

    async def append(self, record: bytes) -> None:
        if (
            len(record) > self._settings.max_page_bytes
            or self.size_bytes + len(record) > self._settings.max_file_bytes
        ):
            raise InventoryLimitExceededException(part=self._part)

        if len(self._buffer) + len(record) > self._settings.buffer_bytes:
            await self.flush()

        if len(record) >= self._settings.buffer_bytes:
            await self._write(record)
        else:
            self._buffer.extend(record)

        self._checksum.update(record)
        self.size_bytes += len(record)

    async def flush(self) -> None:
        if self._buffer:
            await self._write(bytes(self._buffer))
            self._buffer.clear()

    async def _write(self, data: bytes) -> None:
        written = await file_operation(self._file.write, data)

        if written != len(data):
            raise InventoryFileException()

    def hexdigest(self) -> str:
        return self._checksum.hexdigest()
