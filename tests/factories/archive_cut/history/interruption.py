import asyncio
import multiprocessing
import os
from pathlib import Path

from httpx2 import Request, Response
from msgspec import json
from sqlalchemy import URL
from sqlalchemy.ext.asyncio import create_async_engine

from tests.factories.archive_cut.history.pins import SnapshotPins
from tests.factories.archive_cut.history.reader import ArchiveHistory
from tests.factories.archive_cut.storage import ChangefeedJob, open_cuts


def _start_pin(
    database: URL,
    endpoint: str,
    checkpoint: str,
    job: ChangefeedJob,
    request_path: Path,
    after_write: bool,
) -> None:
    async def before_put(request: Request) -> None:
        if request.method == "PUT" and request.url.path.endswith("/ready.json"):
            os._exit(72)

    async def after_put(response: Response) -> None:
        request = response.request
        if request.method == "PUT" and request.url.path.endswith("/ready.json"):
            response.raise_for_status()
            os._exit(73)

    async def run() -> None:
        engine = create_async_engine(database)
        try:
            async with open_cuts(engine, endpoint, checkpoint, job) as cuts:
                history = ArchiveHistory(cuts=cuts)
                pins = SnapshotPins(history=history)
                request = await pins.prepare(await history.latest(), until=None)
                with request_path.open("xb") as file:
                    file.write(json.encode(request))
                    file.flush()
                    os.fsync(file.fileno())

                if after_write:
                    cuts.archive.event_hooks["response"].append(after_put)
                else:
                    cuts.archive.event_hooks["request"].append(before_put)

                await pins.pin(request)
        finally:
            await engine.dispose()

    asyncio.run(run())


async def interrupt_pin(
    database: URL,
    endpoint: str,
    checkpoint: str,
    job: ChangefeedJob,
    request_path: Path,
    *,
    after_write: bool,
) -> None:
    process = multiprocessing.get_context("spawn").Process(
        target=_start_pin,
        args=(database, endpoint, checkpoint, job, request_path, after_write),
    )
    process.start()
    try:
        await asyncio.to_thread(process.join, 20)
        assert process.exitcode == (73 if after_write else 72)
    finally:
        if process.is_alive():
            process.kill()
            process.join()
        process.close()
