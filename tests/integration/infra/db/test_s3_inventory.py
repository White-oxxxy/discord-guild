import asyncio
import multiprocessing
import os
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import UUID

import pytest
from httpx2 import HTTPStatusError, ReadTimeout, Request, Response
from sqlalchemy.ext.asyncio import create_async_engine

from src.infra.db.models.base import BaseModel
from tests.factories.block_history import append, snapshot
from tests.factories.changefeed import object_keys
from tests.factories.inventory_checkpoint import inventory_directory, read_checkpoint
from tests.factories.inventory_cleanup import CleanupStatus, collect_inventory
from tests.factories.paged_inventory import Receipt, export_inventory
from tests.factories.s3_inventory import inventory, publish, restore_inventory, storage
from tests.fixtures.changefeed import ChangefeedStand


def interrupted_writer(
    endpoint: str, receipt: Receipt, checkpoint: str, stop_after: str
) -> None:
    async def interrupt(response: Response) -> None:
        response.raise_for_status()
        if response.request.url.path.endswith("/" + stop_after):
            os._exit(73)

    async def run() -> None:
        async with storage(endpoint) as client:
            client.event_hooks["response"].append(interrupt)
            await publish(client, receipt, checkpoint)

    asyncio.run(run())


async def test_restart_after_interrupted_upload(
    changefeed_stand: ChangefeedStand, tmp_path: Path
) -> None:
    endpoint = changefeed_stand.endpoint
    bucket = endpoint.rsplit("/", 1)[0] + "/guildreceipts/"
    checkpoint = bucket + "latest.json"
    engine = create_async_engine(changefeed_stand.database)
    stream = UUID(int=1)

    try:
        async with engine.begin() as connection:
            await connection.run_sync(BaseModel.metadata.create_all)
            await append(connection, stream, 1, 33, (("history", "1"),))

        first = await export_inventory(
            engine, (await snapshot(engine)).heads.cut, tmp_path / "first"
        )
        async with storage(endpoint) as client:
            (await client.put("")).raise_for_status()
            (await client.put(bucket)).raise_for_status()
            await publish(client, first, checkpoint, initialize=True)

        async with engine.begin() as connection:
            await append(connection, stream, 34, 65, (("history", "1"),))

        cut = (await snapshot(engine)).heads.cut
        full = await export_inventory(engine, cut, tmp_path / "full")

        for stop_after, count in (("heads", 3), ("blocks", 5)):
            writer = multiprocessing.get_context("spawn").Process(
                target=interrupted_writer, args=(endpoint, full, checkpoint, stop_after)
            )
            writer.start()
            try:
                await asyncio.to_thread(writer.join, 20)
                assert writer.exitcode == 73
            finally:
                if writer.is_alive():
                    writer.kill()
                    writer.join()
                writer.close()

            async with storage(endpoint) as client:
                assert len(await object_keys(client)) == count
                previous = await restore_inventory(
                    client, checkpoint, tmp_path / stop_after
                )
                assert previous == replace(first, directory=tmp_path / stop_after)

            updated = await export_inventory(
                engine, cut, tmp_path / f"retry-{stop_after}", previous=previous
            )
            assert updated == replace(full, directory=updated.directory)

        async with storage(endpoint) as client:
            grace = timedelta(hours=1)
            sealed = await collect_inventory(client, checkpoint, grace=grace)
            assert sealed.status == CleanupStatus.SEALED
            pointer, _ = await read_checkpoint(client, checkpoint)
            assert pointer.cleanup and pointer.cleanup.delete_after

            with patch(
                "tests.factories.inventory_cleanup.server_time",
                return_value=pointer.cleanup.delete_after + timedelta(seconds=1),
            ):
                swept = await collect_inventory(client, checkpoint, grace=grace)

            assert swept.status == CleanupStatus.COMPLETED
            assert swept.deleted == 3
            assert len(await object_keys(client)) == 2
            retained = await restore_inventory(
                client, checkpoint, tmp_path / "retained"
            )
            assert retained == replace(first, directory=retained.directory)
            await publish(client, full, checkpoint)
    finally:
        await engine.dispose()

    async with storage(endpoint) as client:
        committed = (await client.get(checkpoint)).content
        await publish(client, full, checkpoint)
        with pytest.raises(AssertionError, match="Stale inventory"):
            await publish(client, first, checkpoint)
        with pytest.raises(AssertionError, match="Conflicting inventory"):
            await publish(client, replace(first, cut=full.cut), checkpoint)
        assert (await client.get(checkpoint)).content == committed

        restored = await restore_inventory(client, checkpoint, tmp_path / "restored")
        assert restored == replace(full, directory=restored.directory)

        pointer, _ = await read_checkpoint(client, checkpoint)
        key = f"{inventory_directory(pointer)}/blocks"
        (await client.put(key, content=b"broken")).raise_for_status()
        target = tmp_path / "damaged"
        with pytest.raises(AssertionError, match="Remote inventory damaged"):
            await restore_inventory(client, checkpoint, target)
        assert not target.exists()

        (await client.delete(key)).raise_for_status()
        with pytest.raises(HTTPStatusError) as error:
            await restore_inventory(client, checkpoint, target)
        assert error.value.response.status_code == 404
        assert not target.exists()


async def test_two_writers_without_shared_disk(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive

    with TemporaryDirectory() as work:
        root = Path(work)
        first = inventory(root / "one", 1)
        second = inventory(root / "two", 2)
        third = inventory(root / "three", 3)
        fourth = inventory(root / "four", 4)

        async with (
            asyncio.timeout(30),
            storage(endpoint) as slow,
            storage(endpoint) as fast,
        ):
            waiting = asyncio.Event()
            resume = asyncio.Event()
            statuses = []

            async def pause(request: Request) -> None:
                if request.method == "PUT" and str(request.url) == checkpoint:
                    waiting.set()
                    await resume.wait()

            async def observe(response: Response) -> None:
                if (
                    response.request.method == "PUT"
                    and str(response.request.url) == checkpoint
                ):
                    statuses.append(response.status_code)

            slow.event_hooks["request"].append(pause)
            slow.event_hooks["response"].append(observe)

            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(publish(slow, second, checkpoint, initialize=True))
                await waiting.wait()
                await publish(fast, first, checkpoint, initialize=True)
                resume.set()

            assert statuses == [412, 200]
            waiting.clear()
            resume.clear()

            async def stale_writer() -> None:
                with pytest.raises(AssertionError, match="Stale inventory"):
                    await publish(slow, third, checkpoint)

            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(stale_writer())
                await waiting.wait()
                await publish(fast, fourth, checkpoint)
                resume.set()

            assert statuses == [412, 200, 412]

            async def lose_ack(response: Response) -> None:
                if (
                    response.request.method == "PUT"
                    and str(response.request.url) == checkpoint
                ):
                    response.raise_for_status()
                    raise ReadTimeout("Lost receipt acknowledgement")

            fast.event_hooks["response"].append(lose_ack)
            latest = inventory(root / "five", 5)
            await publish(fast, latest, checkpoint)

    assert not root.exists()
    async with storage(endpoint) as reader:
        destination = tmp_path / "recovered"
        restored = await restore_inventory(reader, checkpoint, destination)
        assert restored == replace(latest, directory=destination)
        assert (destination / "blocks").read_bytes() == b"5"

        (await reader.delete(checkpoint)).raise_for_status()
        with pytest.raises(HTTPStatusError) as error:
            await publish(reader, restored, checkpoint)
        assert error.value.response.status_code == 404
        assert (await reader.get(checkpoint)).status_code == 404
