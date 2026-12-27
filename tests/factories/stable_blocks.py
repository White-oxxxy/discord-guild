import json
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
from itertools import batched
from uuid import UUID

from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncConnection

from tests.factories.changefeed import TABLES
from tests.factories.history_ranges import HistoryHeads, SequenceKey, history_ranges

BLOCK = 32
type BlockKey = tuple[str, UUID | SequenceKey, int]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BlockInventory:
    heads: HistoryHeads
    hashes: dict[BlockKey, bytes]
    rows: int


def block_start(position: int, size: int = BLOCK) -> int:
    assert position > 0
    assert type(size) is int and size > 0, "Invalid block size"

    return ((position - 1) // size) * size + 1


async def read_inventory(
    connection: AsyncConnection,
    cut: Decimal,
    previous: HistoryHeads | None = None,
) -> BlockInventory:
    streams, events, sequences, entries = TABLES
    versions = {}
    positions = {}
    digests = {}
    count = 0

    def add(key: BlockKey, row) -> None:
        nonlocal count
        if key not in digests:
            digests[key] = sha256()

        encoded = json.dumps(
            dict(row),
            default=str,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        digests[key].update(encoded.encode())
        digests[key].update(b"\n")
        count += 1

    async with connection.stream(
        select(streams).order_by(streams.c.aggregate_id)
    ) as result:
        async for row in result.mappings():
            versions[row.aggregate_id] = (
                row.aggregate_type,
                row.stream_key,
                row.current_version,
            )
            add((streams.name, row.aggregate_id, 0), row)

    async with connection.stream(
        select(sequences).order_by(*sequences.primary_key.columns)
    ) as result:
        async for row in result.mappings():
            pair = row.sequence_name, row.sequence_key
            positions[pair] = int(row.last_position)
            add((sequences.name, pair, 0), row)

    heads = HistoryHeads(cut=cut, streams=versions, sequences=positions)
    if previous is None:
        previous = HistoryHeads(cut=Decimal(0), streams={}, sequences={})

    changed, extended = history_ranges(previous, heads)

    for batch in batched(changed.items(), 64):
        starts = {
            key: block_start(interval.start) for key, interval in batch if interval
        }
        if not starts:
            continue

        filters = [
            and_(events.c.aggregate_id == key, events.c.aggregate_version >= start)
            for key, start in starts.items()
        ]
        statement = (
            select(events).where(or_(*filters)).order_by(*events.primary_key.columns)
        )

        async with connection.stream(statement) as result:
            async for row in result.mappings():
                assert row.aggregate_version == starts[row.aggregate_id], "Event gap"
                starts[row.aggregate_id] += 1
                add(
                    (events.name, row.aggregate_id, block_start(row.aggregate_version)),
                    row,
                )

        for key, following in starts.items():
            assert following == changed[key].stop, "Incomplete stream"

    for group in batched(extended.items(), 64):
        next_positions = {key: block_start(interval.start) for key, interval in group}
        conditions = [
            and_(
                entries.c.sequence_name == name,
                entries.c.sequence_key == key,
                entries.c.position >= start,
            )
            for (name, key), start in next_positions.items()
        ]
        statement = (
            select(entries)
            .where(or_(*conditions))
            .order_by(
                entries.c.sequence_name, entries.c.sequence_key, entries.c.position
            )
        )

        async with connection.stream(statement) as result:
            async for row in result.mappings():
                pair = row.sequence_name, row.sequence_key
                position = int(row.position)
                assert position == next_positions[pair], "Position gap"
                next_positions[pair] += 1
                add((entries.name, pair, block_start(position)), row)

        for pair, following in next_positions.items():
            assert following == extended[pair].stop, "Incomplete sequence"

    return BlockInventory(
        heads=heads,
        hashes={key: digest.digest() for key, digest in digests.items()},
        rows=count,
    )
