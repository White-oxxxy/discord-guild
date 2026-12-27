from builtins import anext
from collections.abc import AsyncIterator
from dataclasses import dataclass
from hashlib import sha256

from src.infra.adapters.archive.inventory.codec import InventoryPart, encode_record
from src.infra.adapters.archive.inventory.comparison import (
    InventoryComparison,
    InventoryStreamOrigins,
)
from src.infra.adapters.archive.inventory.exception import InventoryHistoryGapException
from src.infra.adapters.archive.inventory.origin import InventorySnapshot
from src.infra.adapters.archive.inventory.source import (
    ENTRIES,
    EVENTS,
    SEQUENCES,
    STREAMS,
    InventoryRow,
    InventorySourceReader,
)
from src.infra.adapters.archive.settings import InventorySettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryBlocks:
    _source: InventorySourceReader
    _settings: InventorySettings

    async def records(
        self,
        snapshot: InventorySnapshot,
        origins: InventoryStreamOrigins | None = None,
        comparison: InventoryComparison | None = None,
    ) -> AsyncIterator[tuple[InventoryPart, bytes]]:
        for head, body in ((STREAMS, EVENTS), (SEQUENCES, ENTRIES)):
            rows = self._source.rows(body, snapshot)

            async for header in self._source.rows(head, snapshot):
                key = (head.table.name, *header.owner)
                digest = sha256(header.data).hexdigest()
                record = (key, header.number, header.stream, digest)

                last = await comparison.match(record) if comparison else None

                if head is STREAMS and origins is not None:
                    origins.append(header, existing=last is not None)

                yield "heads", encode_record(record)

                async for block in self._blocks(
                    body.table.name, header, rows, comparison, last or 0
                ):
                    yield "blocks", block

            if await anext(rows, None) is not None:
                raise InventoryHistoryGapException(table=body.table.name)

        if comparison is not None:
            await comparison.finish()

    async def _blocks(
        self,
        table: str,
        header: InventoryRow,
        rows: AsyncIterator[InventoryRow],
        comparison: InventoryComparison | None,
        last: int,
    ) -> AsyncIterator[bytes]:
        key = (table, *header.owner)
        size = self._settings.block_size
        previous_start = 1
        previous = None

        if comparison is not None and comparison.size != size and last > 0:
            previous = sha256()

        for start in range(1, header.number + 1, size):
            checksum = sha256()
            stop = min(header.number + 1, start + size)

            for number in range(start, stop):
                row = await anext(rows, None)

                if row is None or row.owner != header.owner or row.number != number:
                    raise InventoryHistoryGapException(table=table)

                checksum.update(row.data)

                if comparison is None or number > last:
                    continue

                if previous is not None:
                    previous.update(row.data)

                if number == last or number % comparison.size == 0:
                    digest = previous if previous is not None else checksum
                    await comparison.check_block(
                        key, previous_start, digest.hexdigest()
                    )

                    previous_start = number + 1

                    if previous is not None and number < last:
                        previous = sha256()

            yield encode_record((key, start, checksum.hexdigest()))
