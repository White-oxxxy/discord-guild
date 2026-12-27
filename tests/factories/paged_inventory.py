import asyncio
import json
from builtins import anext
from collections.abc import AsyncIterator, Generator, Iterator
from contextlib import closing
from dataclasses import dataclass, field, replace
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import BinaryIO

from sqlalchemy import and_, false, or_, select, tuple_
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.factories.changefeed import TABLES
from tests.factories.inventory_pages import (
    ProgressHook,
    Ranges,
    ScannedHeads,
    changes,
    encode,
    head_pages,
    pages,
)
from tests.factories.stable_blocks import BLOCK, block_start


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryVersion:
    cut: Decimal
    size: int
    heads: str
    blocks: str
    layout_revision: int = 0


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryComparison:
    previous: InventoryVersion
    result: InventoryVersion
    full: bool


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Receipt(InventoryVersion):
    directory: Path
    comparison: InventoryComparison | None = field(
        default=None, compare=False, repr=False
    )


def version_of(source: Receipt) -> InventoryVersion:
    return InventoryVersion(
        cut=source.cut,
        size=source.size,
        heads=source.heads,
        blocks=source.blocks,
        layout_revision=source.layout_revision,
    )


def records(previous: Receipt | None, name: str) -> Generator[list]:
    if previous is None:
        return

    checksum = sha256()
    with (previous.directory / name).open("rb") as source:
        for line in source:
            checksum.update(line)
            yield json.loads(line)

    expected = previous.heads if name == "heads" else previous.blocks
    assert checksum.hexdigest() == expected, "Previous inventory damaged"


async def write_batch(output: BinaryIO, data: bytes) -> None:
    await asyncio.to_thread(output.write, data)


type Plan = tuple[tuple, int, int]


def read_block(blocks: Iterator[list], key: list, start: int) -> list:
    stored = next(blocks, None)
    assert stored is not None and stored[:2] == [key, start], "Missing old block"
    return stored


async def merge_blocks(
    plans: list[Plan],
    old_blocks: Iterator[list],
    incoming: AsyncIterator[RowMapping],
    table: str,
    owner: tuple,
    number,
    block_size: int,
    rescan_size: int | None,
) -> AsyncIterator[bytes]:
    for identity, old, version in plans:
        key = [table, *map(str, identity)]
        prior = sha256()

        for start in range(1, version + 1, block_size):
            end = min(version, start + block_size - 1)
            stored = None
            if rescan_size is None and start <= old:
                stored = read_block(old_blocks, key, start)

                if end <= old:
                    yield encode(stored)
                    continue

            checksum = sha256()
            for position in range(start, end + 1):
                item = await anext(incoming, None)
                assert item is not None, "Missing row"
                assert (
                    tuple(item[c] for c in owner) == identity
                    and item[number] == position
                ), "History gap"
                data = encode(dict(item))
                checksum.update(data)

                if stored is not None and position == old:
                    assert checksum.hexdigest() == stored[2], "History changed"

                if rescan_size is not None and position <= old:
                    prior.update(data)

                    if position == old or position % rescan_size == 0:
                        earlier = block_start(position, rescan_size)
                        expected = read_block(old_blocks, key, earlier)
                        assert prior.hexdigest() == expected[2], "History changed"
                        prior = sha256()

            yield encode([key, start, checksum.hexdigest()])


async def inventory_rows(
    engine: AsyncEngine,
    cut: Decimal,
    old_heads: Iterator[list],
    old_blocks: Iterator[list],
    page_size: int,
    block_size: int,
    ordered_scan: bool,
    rescan_size: int | None,
    scan: ScannedHeads | None,
    on_progress: ProgressHook | None = None,
) -> AsyncIterator[tuple[bytes, AsyncIterator[bytes]]]:
    prior = next(old_heads, None)
    streams, events, sequences, entries = TABLES

    for head, body, number in (
        (streams, events, events.c.aggregate_version),
        (sequences, entries, entries.c.position),
    ):
        keys = tuple(head.primary_key.columns)
        owner = tuple(body.c[column.name] for column in keys)
        order = (*owner, number)

        complete = None
        if ordered_scan and rescan_size is not None:
            complete = changes(
                pages(engine, cut, select(body), order, page_size), on_progress
            )

        async for rows in head_pages(engine, cut, head, page_size, scan):
            filters: Ranges = {}
            plans: list[Plan] = []
            headers = []

            for identity, record in rows:
                key, version, stream, _ = record
                old = 0

                if prior is not None and prior[0] == key:
                    _, known, original, _ = prior
                    assert known <= version and original == stream, "Invalid head"
                    old = known

                    prior = next(old_heads, None)

                headers.append(encode(record))
                plans.append((identity, old, version))

                lower = 0 if rescan_size is not None else old
                if complete is None and lower < version:
                    filters[identity] = and_(
                        tuple_(*owner) == tuple_(*identity),
                        number >= block_start(lower + 1, block_size),
                    )

            if complete is not None:
                incoming = complete
            elif ordered_scan and (body is entries or len(filters) == 1):
                incoming = changes(
                    pages(engine, cut, select(body), order, page_size, ranges=filters),
                    on_progress,
                )
            else:
                query = select(body).where(or_(false(), *filters.values()))
                incoming = changes(
                    pages(engine, cut, query, order, page_size), on_progress
                )

            yield (
                b"".join(headers),
                merge_blocks(
                    plans,
                    old_blocks,
                    incoming,
                    body.name,
                    owner,
                    number,
                    block_size,
                    rescan_size,
                ),
            )

            if filters:
                assert await anext(incoming, None) is None, "Unexpected row"

            if on_progress is not None:
                await on_progress()

        if complete is not None:
            assert await anext(complete, None) is None, "Unexpected row"

    assert prior is None, "Missing history head"
    assert next(old_blocks, None) is None, "Unexpected old block"


async def export_inventory(
    engine: AsyncEngine,
    cut: Decimal,
    destination: Path,
    *,
    previous: Receipt | None = None,
    block_size: int | None = None,
    rebuild: bool = False,
    page_size: int = 64,
    batch_size: int = 64,
    ordered_scan: bool = True,
    scan: ScannedHeads | None = None,
    on_progress: ProgressHook | None = None,
) -> Receipt:
    assert page_size > 0 and batch_size > 0
    assert not destination.exists()

    prior_size = previous.size if previous else BLOCK
    revision = previous.layout_revision if previous else 0
    if previous is not None:
        assert (
            previous.cut < cut
            and revision >= 0
            and prior_size > 0
            and (revision > 0 or prior_size == BLOCK)
        ), "Incompatible inventory"

    if block_size is None:
        block_size = prior_size

    assert type(block_size) is int and block_size > 0, "Invalid block size"
    if block_size != prior_size:
        revision += 1
        rebuild = True

    heads_hash = sha256()
    blocks_hash = sha256()

    with TemporaryDirectory(dir=destination.parent) as temp:
        staging = Path(temp) / "pending"
        staging.mkdir()

        with (
            closing(records(previous, "heads")) as old_heads,
            closing(records(previous, "blocks")) as old_blocks,
            (staging / "heads").open("wb") as heads,
            (staging / "blocks").open("wb") as blocks,
        ):
            batch = []

            async for data, records_page in inventory_rows(
                engine,
                cut,
                old_heads,
                old_blocks,
                page_size,
                block_size,
                ordered_scan,
                prior_size if previous is None or rebuild else None,
                scan,
                on_progress,
            ):
                heads_hash.update(data)
                await write_batch(heads, data)

                async for record in records_page:
                    blocks_hash.update(record)
                    batch.append(record)
                    if len(batch) == batch_size:
                        await write_batch(blocks, b"".join(batch))
                        batch.clear()

            if batch:
                await write_batch(blocks, b"".join(batch))

        if scan is not None:
            assert heads_hash.hexdigest() == scan.checksum, "Header scan damaged"

        staging.rename(destination)

    receipt = Receipt(
        directory=destination,
        cut=cut,
        size=block_size,
        layout_revision=revision,
        heads=heads_hash.hexdigest(),
        blocks=blocks_hash.hexdigest(),
    )

    if previous is None:
        return receipt

    comparison = InventoryComparison(
        previous=version_of(previous),
        result=version_of(receipt),
        full=rebuild and ordered_scan and scan is None,
    )
    return replace(receipt, comparison=comparison)
