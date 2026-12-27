import asyncio
import multiprocessing
import os
import tempfile
from decimal import Decimal
from pathlib import Path

from httpx2 import Response
from sqlalchemy import URL
from sqlalchemy.ext.asyncio import create_async_engine

from tests.factories.archive_cut.storage import ChangefeedJob, open_cuts
from tests.factories.inventory_failover.election import InventoryElection
from tests.factories.inventory_failover.timing import FailoverSettings
from tests.factories.inventory_writer import InventoryWriter
from tests.factories.s3_inventory import storage


def _stop_owner_after_put(
    database: URL,
    endpoint: str,
    checkpoint: str,
    target: Decimal | ChangefeedJob,
    stop_after: str,
    folder: Path,
    settings: FailoverSettings,
) -> None:
    tempfile.tempdir = str(folder)

    async def interrupt(response: Response) -> None:
        request = response.request
        if request.method == "PUT" and request.url.path.endswith("/" + stop_after):
            response.raise_for_status()
            os._exit(73)

    async def run() -> None:
        engine = create_async_engine(database)
        try:
            if isinstance(target, ChangefeedJob):
                async with open_cuts(engine, endpoint, checkpoint, target) as cuts:
                    election = InventoryElection(cuts=cuts, settings=settings)
                    writer = await election.activate(previous=None)
                    cuts.archive.event_hooks["response"].append(interrupt)
                    await writer.run_once()
                return

            async with storage(endpoint) as client:
                writer = await InventoryWriter.start(
                    engine=engine, client=client, checkpoint=checkpoint
                )
                client.event_hooks["response"].append(interrupt)
                writer.request(target)
                await writer.run_once()
        finally:
            await engine.dispose()

    asyncio.run(run())


async def interrupt_owner(
    *,
    database: URL,
    endpoint: str,
    checkpoint: str,
    target: Decimal | ChangefeedJob,
    stop_after: str,
    folder: Path,
    settings: FailoverSettings = FailoverSettings(),
) -> None:
    process = multiprocessing.get_context("spawn").Process(
        target=_stop_owner_after_put,
        args=(database, endpoint, checkpoint, target, stop_after, folder, settings),
    )
    process.start()
    try:
        await asyncio.to_thread(process.join, 20)
        assert process.exitcode == 73
    finally:
        if process.is_alive():
            process.kill()
            process.join()
        process.close()
