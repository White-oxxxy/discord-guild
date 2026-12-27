import asyncio
import gc
import multiprocessing
import tracemalloc
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from time import perf_counter
from unittest.mock import patch

from asyncpg import Record
from asyncpg.cursor import Cursor
from sqlalchemy import URL, Select, event
from sqlalchemy.ext.asyncio import create_async_engine

from src.infra.adapters.archive.inventory.codec import encode_record
from src.infra.adapters.archive.inventory.origin import InventorySnapshot
from src.infra.adapters.archive.inventory.receipt import (
    InventoryBaseline,
    InventoryReceipt,
)
from src.infra.adapters.archive.inventory.source import (
    InventoryPage,
    InventorySourceReader,
    InventoryTable,
)
from src.infra.adapters.archive.settings import InventorySettings
from tests.factories.inventory_builder import inventory_builder
from tests.factories.inventory_cost.metrics import peak_rss_bytes


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryMemoryCase:
    url: URL
    settings: InventorySettings
    destination: Path
    previous: InventoryBaseline
    cut: Decimal
    fixed_limit: bool


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InventoryMemorySample:
    event_selects: int
    fetched: int
    encoded: int
    largest_fetch: int
    largest_payload_bytes: int
    rss_before: int
    rss_peak: int
    python_peak: int
    build_ms: float


async def _measure(
    case: InventoryMemoryCase,
) -> tuple[InventoryReceipt, InventoryMemorySample]:
    engine = create_async_engine(case.url)
    builder = inventory_builder(engine, case.settings)
    read_page = InventorySourceReader._read_page
    original = Cursor.fetch
    event_selects = fetched = encoded = 0
    largest_fetch = largest_payload_bytes = 0

    async def fixed_page(
        reader: InventorySourceReader,
        table: InventoryTable,
        snapshot: InventorySnapshot,
        statement: Select,
        keys: tuple[str, ...],
        _limit: int,
    ) -> InventoryPage:
        return await read_page(
            reader, table, snapshot, statement, keys, case.settings.page_size
        )

    def count_selects(_conn, _cursor, statement: str, *_args) -> None:
        nonlocal event_selects

        if statement.startswith("SELECT ") and "FROM domain_events" in statement:
            event_selects += 1

    async def fetch(
        cursor: Cursor, count: int, *, timeout: float | None = None
    ) -> list[Record]:
        nonlocal fetched, largest_fetch, largest_payload_bytes

        rows = await original(cursor, count, timeout=timeout)

        if rows and "aggregate_version" in rows[0]:
            fetched += len(rows)
            largest_fetch = max(largest_fetch, len(rows))
            size = sum(len(row["payload"]["body"]) for row in rows)
            largest_payload_bytes = max(largest_payload_bytes, size)

        return rows

    def encode(data: object) -> bytes:
        nonlocal encoded

        if isinstance(data, dict) and "aggregate_version" in data:
            encoded += 1

        return encode_record(data)

    try:
        async with engine.begin() as connection:
            await connection.exec_driver_sql("SELECT 1")

        event.listen(engine.sync_engine, "before_cursor_execute", count_selects)

        with (
            patch.object(InventorySourceReader, "_read_page", fixed_page)
            if case.fixed_limit
            else nullcontext(),
            patch.object(Cursor, "fetch", fetch),
            patch("src.infra.adapters.archive.inventory.source.encode_record", encode),
        ):
            gc.collect()
            rss_before = peak_rss_bytes()
            tracemalloc.start()

            try:
                start = perf_counter()
                result = await builder.build(
                    case.destination, cut=case.cut, previous=case.previous
                )
                build_ms = (perf_counter() - start) * 1000
                _, python_peak = tracemalloc.get_traced_memory()
                rss_peak = peak_rss_bytes()
            finally:
                tracemalloc.stop()

        return result, InventoryMemorySample(
            event_selects=event_selects,
            fetched=fetched,
            encoded=encoded,
            largest_fetch=largest_fetch,
            largest_payload_bytes=largest_payload_bytes,
            rss_before=rss_before,
            rss_peak=rss_peak,
            python_peak=python_peak,
            build_ms=round(build_ms, 2),
        )
    finally:
        await engine.dispose()


def _run(
    case: InventoryMemoryCase,
) -> tuple[InventoryReceipt, InventoryMemorySample]:
    return asyncio.run(_measure(case))


async def measure_memory(
    case: InventoryMemoryCase,
) -> tuple[InventoryReceipt, InventoryMemorySample]:
    loop = asyncio.get_running_loop()

    with ProcessPoolExecutor(
        max_workers=1, mp_context=multiprocessing.get_context("spawn")
    ) as pool:
        return await loop.run_in_executor(pool, _run, case)
