import asyncio
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import BinaryIO
from unittest.mock import patch
from uuid import UUID

import pytest
from httpx2 import Request, Response
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.models.event_store import DomainEventModel
from tests.factories.block_history import append, timestamp
from tests.factories.changefeed import object_keys
from tests.factories.inventory_checkpoint import InvalidCheckpoint, read_checkpoint
from tests.factories.inventory_refresh import InventoryRefresher, RefreshStatus
from tests.factories.inventory_writer import InventoryWriter, WriterStatus
from tests.factories.paged_inventory import export_inventory, write_batch
from tests.factories.s3_inventory import restore_inventory, storage

ROUNDS = 5


async def append_version(engine: AsyncEngine, version: int) -> Decimal:
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), version, version, (("history", "1"),))

    return await timestamp(engine)


async def test_independent_writers_can_starve_every_full_scan(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
) -> None:
    verifier = inventory_refresher
    engine = verifier.engine
    endpoint, checkpoint = inventory_archive
    initial = await timestamp(engine)
    await verifier.refresh(initial, rebuild=True)

    responses: list[int] = []
    increments: list[Decimal] = []
    ages = []

    async def record(response: Response) -> None:
        if response.request.method == "PUT" and str(response.request.url) == checkpoint:
            responses.append(response.status_code)

    async with storage(endpoint) as other:
        writer = InventoryRefresher(engine=engine, client=other, checkpoint=checkpoint)

        async def overtake(request: Request) -> None:
            if request.method != "PUT" or str(request.url) != checkpoint:
                return

            cut = await append_version(engine, 36 + len(increments))
            assert await writer.refresh(cut) == RefreshStatus.PUBLISHED
            increments.append(cut)

        verifier.client.event_hooks["request"].append(overtake)
        verifier.client.event_hooks["response"].append(record)

        for _ in range(ROUNDS):
            with pytest.raises(InvalidCheckpoint, match="generation changed"):
                await verifier.refresh(await timestamp(engine), rebuild=True)

            ages.append(int(await timestamp(engine)) - int(initial))

        current, _ = await read_checkpoint(other, checkpoint)
        assert current.last_full_cut == initial
        assert current.cut == increments[-1]
        assert len(increments) == ROUNDS
        assert responses == [412] * ROUNDS

        lag_ns = int(current.cut) - int(initial)
        print(
            f"independent updates={len(increments)} conflicts={len(responses)} lag_ns={lag_ns} ages_ns={ages}"
        )


async def test_single_writer_finishes_every_full_scan_while_events_keep_arriving(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    tmp_path: Path,
) -> None:
    engine = inventory_refresher.engine
    client = inventory_refresher.client
    endpoint, checkpoint = inventory_archive
    writer = await InventoryWriter.start(
        engine=engine, client=client, checkpoint=checkpoint
    )
    initial = await timestamp(engine)
    writer.request(initial, rebuild=True)
    assert await writer.run_once() == WriterStatus.VERIFIED

    responses: list[int] = []
    increments: list[Decimal] = []
    ages = []

    async def record(response: Response) -> None:
        if response.request.method == "PUT" and str(response.request.url) == checkpoint:
            responses.append(response.status_code)

    async def queue_change(request: Request) -> None:
        if request.method != "PUT" or str(request.url) != checkpoint:
            return

        cut = await append_version(engine, 36 + len(increments))
        writer.request(cut)
        increments.append(cut)
        assert await writer.run_once() == WriterStatus.BUSY

    client.event_hooks["response"].append(record)
    async with storage(endpoint) as reader:
        for _ in range(ROUNDS):
            full = await timestamp(engine)
            writer.request(full, rebuild=True)
            client.event_hooks["request"].append(queue_change)
            assert await writer.run_once() == WriterStatus.VERIFIED
            client.event_hooks["request"].remove(queue_change)

            active, _ = await read_checkpoint(reader, checkpoint)
            assert active.cut == active.last_full_cut == full
            assert full < increments[-1]

            assert await writer.run_once() == WriterStatus.UPDATED
            current, _ = await read_checkpoint(reader, checkpoint)
            assert current.cut == increments[-1]
            assert current.last_full_cut == full
            assert current.generation != active.generation
            assert current.writer_id == writer.writer_id
            ages.append(int(await timestamp(engine)) - int(full))

        assert await writer.run_once() == WriterStatus.IDLE
        assert len(increments) == ROUNDS
        assert responses == [200] * (ROUNDS * 2)

        final, _ = await read_checkpoint(reader, checkpoint)
        assert final.last_full_cut is not None
        lag_ns = int(final.cut) - int(final.last_full_cut)
        print(
            f"single updates={len(increments)} conflicts={responses.count(412)} lag_ns={lag_ns} ages_ns={ages}"
        )

        restored = await restore_inventory(reader, checkpoint, tmp_path / "restored")
        expected = await export_inventory(engine, increments[-1], tmp_path / "expected")
        assert restored == replace(expected, directory=restored.directory)


async def test_events_during_open_scan_use_one_follow_up_at_the_latest_allowed_cut(
    inventory_refresher: InventoryRefresher,
    tmp_path: Path,
) -> None:
    engine = inventory_refresher.engine
    client = inventory_refresher.client
    checkpoint = inventory_refresher.checkpoint
    writer = await InventoryWriter.start(
        engine=engine, client=client, checkpoint=checkpoint, block_size=64
    )
    first = await append_version(engine, 36)
    writer.request(first)
    scanning = asyncio.Event()
    release = asyncio.Event()

    async def pause(output: BinaryIO, data: bytes) -> None:
        await write_batch(output, data)
        if not scanning.is_set():
            scanning.set()
            await release.wait()

    queued: list[Decimal] = []
    with patch("tests.factories.paged_inventory.write_batch", new=pause):
        async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
            active = tasks.create_task(writer.run_once())
            await scanning.wait()
            for version in range(37, 42):
                cut = await append_version(engine, version)
                queued.append(cut)
                writer.request(cut, rebuild=version == 38)

            assert await writer.run_once() == WriterStatus.BUSY
            release.set()

    assert active.result() == WriterStatus.VERIFIED
    intermediate, _ = await read_checkpoint(client, checkpoint)
    assert intermediate.cut == intermediate.last_full_cut == first
    assert (intermediate.format_version, intermediate.layout_revision) == (3, 1)

    excluded = await append_version(engine, 42)
    assert await writer.run_once() == WriterStatus.VERIFIED
    assert await writer.run_once() == WriterStatus.IDLE
    merged, _ = await read_checkpoint(client, checkpoint)
    assert merged.cut == merged.last_full_cut == queued[-1] < excluded
    assert merged.writer_id == intermediate.writer_id
    assert len(await object_keys(client)) == 6

    restored = await restore_inventory(client, checkpoint, tmp_path / "merged")
    expected = await export_inventory(
        engine, queued[-1], tmp_path / "expected", block_size=64
    )
    assert restored == replace(expected, directory=restored.directory)

    writer.request(excluded)
    assert await writer.run_once() == WriterStatus.UPDATED
    final, _ = await read_checkpoint(client, checkpoint)
    assert final.cut == excluded
    assert final.last_full_cut == queued[-1]


async def test_new_signals_cannot_downgrade_a_failed_full_scan(
    inventory_refresher: InventoryRefresher,
) -> None:
    engine = inventory_refresher.engine
    client = inventory_refresher.client
    checkpoint = inventory_refresher.checkpoint
    writer = await InventoryWriter.start(
        engine=engine, client=client, checkpoint=checkpoint
    )
    writer.request(await timestamp(engine))
    assert await writer.run_once() == WriterStatus.VERIFIED
    _, initial = await read_checkpoint(client, checkpoint)

    async with engine.begin() as connection:
        await connection.execute(
            update(DomainEventModel)
            .where(DomainEventModel.aggregate_version == 17)
            .values(payload={"corrupt": True})
        )

    for version in (36, 37):
        writer.request(await append_version(engine, version), rebuild=version == 36)
        with pytest.raises(AssertionError, match="History changed"):
            await writer.run_once()

    assert (await client.get(checkpoint)).content == initial.content
    assert len(await object_keys(client)) == 2
