import asyncio
import gc
import multiprocessing
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

from httpx2 import Response
from sqlalchemy import URL, event
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from tests.factories.inventory_cost.history import Comparison
from tests.factories.inventory_cost.metrics import Traffic, peak_rss_bytes, transfer
from tests.factories.paged_inventory import export_inventory
from tests.factories.s3_inventory import publish, restore_inventory, storage


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Sample:
    application: str
    pages: int
    start: float
    finish: float
    build_ms: float
    rss_before: int
    rss_peak: int
    traffic: Traffic


async def measure(
    database: URL, archive: tuple[str, str], case: Comparison, folder: Path
) -> Sample:
    application = f"inventory-{uuid4().hex}"
    engine = create_async_engine(
        database,
        connect_args={"server_settings": {"application_name": application}},
    )
    endpoint, target = archive
    checkpoint = target.replace("latest.json", f"{application}.json")
    responses: list[Response] = []
    pages = 0

    async def record(response: Response) -> None:
        responses.append(response)

    def count(_conn, _cursor, statement: str, *_args) -> None:
        nonlocal pages
        if statement.startswith("SELECT "):
            pages += 1

    try:
        async with engine.begin() as connection:
            await connection.exec_driver_sql("SELECT 1")

        async with storage(endpoint) as client:
            await publish(client, case.previous, checkpoint, initialize=True)
            gc.collect()
            rss_before = peak_rss_bytes()

            client.event_hooks["response"].append(record)
            event.listen(engine.sync_engine, "before_cursor_execute", count)
            start = perf_counter()
            try:
                base = await restore_inventory(client, checkpoint, folder / "base")
                begin = perf_counter()
                current = await export_inventory(
                    engine,
                    case.expected.cut,
                    folder / "current",
                    previous=base,
                    rebuild=case.rebuild,
                    ordered_scan=case.ordered_scan,
                    page_size=case.page_size,
                )
                build_ms = (perf_counter() - begin) * 1000
                await publish(client, current, checkpoint)
                finish = perf_counter()
                rss_peak = peak_rss_bytes()
            finally:
                event.remove(engine.sync_engine, "before_cursor_execute", count)
                client.event_hooks["response"].remove(record)

            traffic = transfer(responses)
            assert (traffic.gets, traffic.puts) == (4, 3)
            assert current == replace(case.expected, directory=current.directory)

            restored = await restore_inventory(client, checkpoint, folder / "verified")
            assert restored == replace(current, directory=restored.directory)

            return Sample(
                application=application,
                pages=pages,
                start=start,
                finish=finish,
                build_ms=build_ms,
                rss_before=rss_before,
                rss_peak=rss_peak,
                traffic=traffic,
            )
    finally:
        await engine.dispose()


def run_export(database: URL, archive: tuple[str, str], case: Comparison) -> Sample:
    with TemporaryDirectory() as folder:
        return asyncio.run(measure(database, archive, case, Path(folder)))


@contextmanager
def launch(
    engine: AsyncEngine, archive: tuple[str, str], case: Comparison
) -> Iterator[asyncio.Future[Sample]]:
    loop = asyncio.get_running_loop()
    with ProcessPoolExecutor(
        max_workers=1, mp_context=multiprocessing.get_context("spawn")
    ) as pool:
        yield loop.run_in_executor(pool, run_export, engine.url, archive, case)
