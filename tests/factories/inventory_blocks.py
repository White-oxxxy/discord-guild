from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncConnection

from tests.factories.history_ranges import HistoryHeads
from tests.factories.stable_blocks import BLOCK, read_inventory

STREAMS = 64
LEAVES = 256
EMPTY = sha256(b"").digest()


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class BlockChanges:
    heads: HistoryHeads
    hashes: dict[int, bytes]
    rows: int


async def read_blocks(
    connection: AsyncConnection,
    cut: Decimal,
    previous: HistoryHeads | None,
) -> BlockChanges:
    inventory = await read_inventory(connection, cut, previous)
    heads = inventory.heads
    assert len(heads.streams) == STREAMS and len(heads.sequences) == 1
    assert all(0 < item[2] <= BLOCK * 2 for item in heads.streams.values())
    assert max(heads.sequences.values()) <= STREAMS * BLOCK

    if previous is not None:
        assert previous.streams.keys() == heads.streams.keys()

    offsets = {identity: 2 + i * 2 for i, identity in enumerate(heads.streams)}
    hashes = {}
    metadata = sha256()

    for (table, owner, start), digest in inventory.hashes.items():
        match table:
            case "aggregate_streams":
                metadata.update(digest)

            case "event_sequences":
                hashes[1] = digest

            case "domain_events":
                assert isinstance(owner, UUID)
                hashes[offsets[owner] + (start - 1) // BLOCK] = digest

            case "event_sequence_entries":
                hashes[2 + STREAMS * 2 + (start - 1) // BLOCK] = digest

    hashes[0] = metadata.digest()
    return BlockChanges(heads=heads, hashes=hashes, rows=inventory.rows)


def apply_blocks(
    base: list[bytes], changes: dict[int, bytes], *, tree: bool
) -> list[bytes]:
    result = base.copy()
    offset = LEAVES if tree else 0
    dirty = set()

    for index, digest in changes.items():
        node = offset + index
        if result[node] != digest:
            result[node] = digest
            if tree:
                dirty.add(node // 2)

    while dirty:
        for node in dirty:
            result[node] = sha256(result[2 * node] + result[2 * node + 1]).digest()

        dirty = {node // 2 for node in dirty if node > 1}

    return result


def build_index(changes: dict[int, bytes], *, tree: bool) -> list[bytes]:
    if not tree:
        return apply_blocks([EMPTY] * LEAVES, changes, tree=False)

    leaves = {i: changes.get(i, EMPTY) for i in range(LEAVES)}
    return apply_blocks([b""] * (LEAVES * 2), leaves, tree=True)


def differences(left: list[bytes], right: list[bytes], *, tree: bool) -> list[int]:
    if not tree:
        return [i for i, (a, b) in enumerate(zip(left, right, strict=True)) if a != b]

    pending = [1]
    result = []

    while pending:
        node = pending.pop()
        if left[node] == right[node]:
            continue

        if node >= LEAVES:
            result.append(node - LEAVES)
        else:
            pending.extend((node * 2 + 1, node * 2))

    return result
