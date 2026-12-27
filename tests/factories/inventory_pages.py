import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
from itertools import islice
from tempfile import SpooledTemporaryFile
from uuid import UUID

from sqlalchemy import ColumnElement, Select, Table, and_, false, or_, select, tuple_
from sqlalchemy.engine import RowMapping
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.factories.changefeed import TABLES

HEAD_BUFFER_BYTES = 64 * 1024
STREAMS, _, SEQUENCES, _ = TABLES
type ProgressHook = Callable[[], Awaitable[None]]


class InventoryCutExpired(Exception):
    def __init__(self, cut: Decimal) -> None:
        self.cut = cut
        super().__init__(f"Inventory cut {cut} is below the GC threshold")


def expired_cut(error: DBAPIError) -> bool:
    state = getattr(error.orig, "sqlstate", None)
    return state == "XXUUU" and "must be after replica GC threshold" in str(error.orig)


def encode(value: object) -> bytes:
    return (
        json.dumps(
            value, default=str, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
        + b"\n"
    )


type Ranges = dict[tuple, ColumnElement[bool]]


def remaining_ranges(
    keys: tuple, ranges: Ranges, cursor: tuple | None
) -> ColumnElement[bool]:
    if cursor is None:
        return or_(false(), *ranges.values())

    owner = cursor[:-1]
    current = and_(tuple_(*keys[:-1]) == tuple_(*owner), keys[-1] > cursor[-1])
    ordered = list(ranges)
    following = ordered[ordered.index(owner) + 1 :]

    return or_(current, *(ranges[key] for key in following))


async def pages(
    engine: AsyncEngine,
    cut: Decimal,
    statement: Select,
    keys: tuple,
    limit: int,
    *,
    ranges: Ranges | None = None,
) -> AsyncIterator[list[RowMapping]]:
    query = statement.order_by(*keys).limit(limit)
    cursor = None

    while True:
        page = query
        if ranges is not None:
            page = query.where(remaining_ranges(keys, ranges, cursor))
        elif cursor is not None:
            page = query.where(tuple_(*keys) > tuple_(*cursor))

        try:
            async with engine.begin() as connection:
                await connection.exec_driver_sql(
                    f"SET TRANSACTION AS OF SYSTEM TIME {cut}"
                )
                rows = list((await connection.execute(page)).mappings())
        except DBAPIError as error:
            if expired_cut(error):
                raise InventoryCutExpired(cut) from error
            raise

        if not rows:
            return

        yield rows

        if len(rows) < limit:
            return

        cursor = tuple(rows[-1][column] for column in keys)


async def changes(
    source: AsyncIterator[list[RowMapping]], on_progress: ProgressHook | None = None
) -> AsyncIterator[RowMapping]:
    async for page in source:
        for row in page:
            yield row

        if on_progress is not None:
            await on_progress()


type HeadRecord = tuple[list[str], int, list[str], str]
type HeadPage = list[tuple[tuple, HeadRecord]]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ScannedHeads:
    cut: Decimal
    checksum: str
    streams: SpooledTemporaryFile[bytes]
    sequences: SpooledTemporaryFile[bytes]


def head_record(head: Table, row: RowMapping, identity: tuple) -> HeadRecord:
    key = [head.name, *map(str, identity)]
    digest = sha256(encode(dict(row))).hexdigest()

    if head is STREAMS:
        stream = [row.aggregate_type, row.stream_key]
        return key, int(row.current_version), stream, digest

    return key, int(row.last_position), [], digest


def cached_page(
    source: SpooledTemporaryFile[bytes], head: Table, size: int
) -> HeadPage:
    batch = []
    for line in islice(source, size):
        key, version, stream, digest = json.loads(line)
        assert key[0] == head.name, "Unexpected inventory table"
        identity = (UUID(key[1]),) if head is STREAMS else tuple(key[1:])
        batch.append((identity, (key, version, stream, digest)))

    return batch


async def head_pages(
    engine: AsyncEngine,
    cut: Decimal,
    head: Table,
    size: int,
    scan: ScannedHeads | None = None,
) -> AsyncIterator[HeadPage]:
    if scan is not None:
        assert scan.cut == cut, "Unexpected header cut"
        source = scan.streams if head is STREAMS else scan.sequences
        await asyncio.to_thread(source.seek, 0)
        while batch := await asyncio.to_thread(cached_page, source, head, size):
            yield batch

        return

    keys = tuple(head.primary_key.columns)
    async for rows in pages(engine, cut, select(head), keys, size):
        batch = []
        for row in rows:
            identity = tuple(row[column] for column in keys)
            batch.append((identity, head_record(head, row, identity)))

        yield batch


@asynccontextmanager
async def scan_heads(
    engine: AsyncEngine,
    cut: Decimal,
    page_size: int,
    on_progress: ProgressHook | None = None,
) -> AsyncIterator[ScannedHeads]:
    checksum = sha256()

    with (
        SpooledTemporaryFile(max_size=HEAD_BUFFER_BYTES, mode="w+b") as streams,
        SpooledTemporaryFile(max_size=HEAD_BUFFER_BYTES, mode="w+b") as sequences,
    ):
        for head, output in ((STREAMS, streams), (SEQUENCES, sequences)):
            async for rows in head_pages(engine, cut, head, page_size):
                data = b"".join(encode(record) for _, record in rows)
                checksum.update(data)
                await asyncio.to_thread(output.write, data)
                if on_progress is not None:
                    await on_progress()

        yield ScannedHeads(
            cut=cut,
            checksum=checksum.hexdigest(),
            streams=streams,
            sequences=sequences,
        )
