from builtins import anext
from collections.abc import AsyncIterator
from hashlib import sha256

import msgspec

from src.infra.adapters.archive.inventory.codec import encode_record
from src.infra.adapters.archive.inventory.exception import InventoryComparisonException
from src.infra.adapters.archive.inventory.receipt import InventoryVersion
from src.infra.adapters.archive.inventory.source import SEQUENCES, InventoryRow
from src.infra.adapters.archive.inventory.validator import valid_digest

type InventoryHead = tuple[tuple[str, ...], int, tuple[str, ...], str]


class InventoryStreamOrigins:
    def __init__(self) -> None:
        self._current = sha256()
        self._existing = sha256()

    def append(self, header: InventoryRow, *, existing: bool) -> None:
        record = encode_record((header.owner[0], header.stream_created_at))
        self._current.update(record)

        if existing:
            self._existing.update(record)

    def verified_digest(self, previous: InventoryVersion | None) -> str:
        if (
            previous is not None
            and previous.stream_origins is not None
            and previous.stream_origins != self._existing.hexdigest()
        ):
            raise InventoryComparisonException(part="stream_origins")

        return self._current.hexdigest()


class InventoryComparison:
    def __init__(
        self,
        *,
        heads: AsyncIterator[bytes],
        blocks: AsyncIterator[bytes],
        size: int,
    ) -> None:
        self._heads = heads
        self._blocks = blocks
        self._pending: InventoryHead | None = None
        self.size = size

    async def match(self, head: InventoryHead) -> int | None:
        if self._pending is None:
            self._pending = await self._next_head()

        key, number, stream, digest = head

        if self._pending is None or key < self._pending[0]:
            return None

        old_key, last, original, checksum = self._pending

        if (
            key != old_key
            or stream != original
            or number < last
            or (number == last and digest != checksum)
        ):
            raise InventoryComparisonException(part="heads")

        self._pending = None

        return last

    async def _next_head(self) -> InventoryHead | None:
        record = await anext(self._heads, None)

        if record is None:
            return None

        try:
            head = msgspec.json.decode(record, type=InventoryHead)

        except msgspec.DecodeError:
            raise InventoryComparisonException(part="heads") from None

        key, number, _, checksum = head

        if (
            not key
            or number < 0
            or (key[0] == SEQUENCES.table.name and number == 0)
            or not valid_digest(checksum)
            or encode_record(head) != record
        ):
            raise InventoryComparisonException(part="heads")

        return head

    async def check_block(
        self,
        key: tuple[str, ...],
        start: int,
        digest: str,
    ) -> None:
        record = await anext(self._blocks, None)

        if record != encode_record((key, start, digest)):
            raise InventoryComparisonException(part="blocks")

    async def finish(self) -> None:
        if self._pending is not None or await anext(self._heads, None) is not None:
            raise InventoryComparisonException(part="heads")

        if await anext(self._blocks, None) is not None:
            raise InventoryComparisonException(part="blocks")
