import asyncio
from dataclasses import replace
from pathlib import Path
from typing import BinaryIO
from unittest.mock import patch
from uuid import UUID

import pytest
from sqlalchemy import delete, text
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.models.event_store import EventSequenceEntryModel, EventSequenceModel
from tests.factories.block_history import append, snapshot, timestamp
from tests.factories.inventory_pages import scan_heads
from tests.factories.paged_inventory import (
    Receipt,
    export_inventory,
    records,
    write_batch,
)
from tests.factories.stable_blocks import BlockInventory, BlockKey


def verify_files(receipt: Receipt, expected: BlockInventory) -> None:
    seen: dict[BlockKey, bytes] = {}

    for name in ("heads", "blocks"):
        for record in records(receipt, name):
            table, *parts = record[0]
            key = UUID(parts[0]) if len(parts) == 1 else (parts[0], parts[1])
            start = 0 if name == "heads" else record[1]
            address = table, key, start
            assert address not in seen
            seen[address] = bytes.fromhex(record[-1])

    assert seen == expected.hashes


async def test_scanned_pages_preserve_the_cut_and_close_both_files(
    inventory_engine: AsyncEngine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(
            connection, UUID(int=1), 1, 33, (("history", "1"), ("history", "2"))
        )
        await append(connection, UUID(int=2), 1, 0, ())

    cut = await timestamp(engine)
    original = await export_inventory(engine, cut, tmp_path / "source")
    monkeypatch.setattr("tests.factories.inventory_pages.HEAD_BUFFER_BYTES", 1)

    async with scan_heads(engine, cut, 1) as scan:
        assert scan.checksum == original.heads

        async with engine.begin() as connection:
            await append(connection, UUID(int=3), 1, 1, (("another", "1"),))
        later = await timestamp(engine)

        cached = await export_inventory(
            engine, cut, tmp_path / "cached", scan=scan, page_size=2
        )
        assert cached == replace(original, directory=cached.directory)

        target = tmp_path / "wrong-cut"
        with pytest.raises(AssertionError, match="Unexpected header cut"):
            await export_inventory(engine, later, target, scan=scan)
        assert not target.exists()

        scan.streams.seek(0)
        record = scan.streams.readline()
        scan.streams.seek(0)
        scan.streams.write(record.replace(b"GuildMember", b"OtherMember"))
        with pytest.raises(AssertionError, match="Header scan damaged"):
            await export_inventory(engine, cut, target, scan=scan)
        assert not target.exists()

    assert scan.streams.closed and scan.sequences.closed


async def test_merge_two_cuts_with_backpressure(
    inventory_engine: AsyncEngine, tmp_path: Path
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        for i in (2, 4, 6, 8):
            await append(connection, UUID(int=i), 1, 32, (("history", str(i)),))

    start = await snapshot(engine)
    original = await export_inventory(
        engine, start.heads.cut, tmp_path / "original", page_size=3, batch_size=2
    )
    verify_files(original, start)

    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 1, 0, ())
        await append(
            connection, UUID(int=3), 1, 31, (("history", "3"), ("secondary", "3"))
        )
        await append(connection, UUID(int=4), 33, 131, (("history", "4"),))
        await append(connection, UUID(int=9), 1, 1, (("history", "9"),))

    middle = await snapshot(engine)
    paused = asyncio.Event()
    release = asyncio.Event()
    writes = 0
    destination = tmp_path / "incremental"

    async def slow_write(file: BinaryIO, data: bytes) -> None:
        nonlocal writes
        writes += 1
        assert data.count(b"\n") <= 2

        if Path(file.name).name == "blocks" and not paused.is_set():
            paused.set()
            await release.wait()

        await write_batch(file, data)

    async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
        with patch("tests.factories.paged_inventory.write_batch", slow_write):
            job = tasks.create_task(
                export_inventory(
                    engine,
                    middle.heads.cut,
                    destination,
                    previous=original,
                    page_size=2,
                    batch_size=2,
                )
            )
            await paused.wait()
            count = writes
            async with engine.begin() as connection:
                await append(connection, UUID(int=8), 33, 34, (("history", "8"),))

            assert writes == count
            assert not destination.exists()
            release.set()
            result = await job

    verify_files(result, middle)
    current = await snapshot(engine)
    latest = await export_inventory(
        engine,
        current.heads.cut,
        tmp_path / "latest",
        previous=result,
        page_size=7,
        batch_size=1,
    )
    verify_files(latest, current)
    assert latest.blocks != result.blocks

    full = await export_inventory(
        engine, current.heads.cut, tmp_path / "full", page_size=13, batch_size=5
    )
    assert (latest.heads, latest.blocks) == (full.heads, full.blocks)


async def test_failed_merge_leaves_no_visible_inventory(
    inventory_engine: AsyncEngine, tmp_path: Path
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 1, 65, (("history", "1"),))

    start = await snapshot(engine)
    previous = await export_inventory(engine, start.heads.cut, tmp_path / "original")
    cut = (await snapshot(engine)).heads.cut
    target = tmp_path / "next"
    existing = set(tmp_path.iterdir())

    with pytest.raises(AssertionError, match="Incompatible inventory"):
        await export_inventory(
            engine, cut, target, previous=replace(previous, size=128)
        )

    with (
        patch("tests.factories.paged_inventory.write_batch", side_effect=OSError),
        pytest.raises(OSError),
    ):
        await export_inventory(engine, cut, target, previous=previous)

    assert not target.exists()
    verify_files(previous, start)

    with pytest.raises(AssertionError, match="Previous inventory damaged"):
        await export_inventory(
            engine,
            cut,
            target,
            previous=replace(previous, blocks="invalid"),
            batch_size=1,
        )

    async with engine.begin() as connection:
        await connection.execute(
            delete(EventSequenceEntryModel).where(
                EventSequenceEntryModel.position == 33
            )
        )

    async with engine.connect() as connection:
        newer = (
            await connection.execute(text("SELECT cluster_logical_timestamp()"))
        ).scalar_one()
    with pytest.raises(AssertionError, match="History gap"):
        await export_inventory(engine, newer, target, page_size=5, batch_size=1)

    assert set(tmp_path.iterdir()) == existing


async def test_position_cursor_crosses_sequences_and_skips_unchanged_owners(
    inventory_engine: AsyncEngine, tmp_path: Path
) -> None:
    engine = inventory_engine
    owners = (
        ("a", "1"),
        ("a", "2"),
        ("b", "1"),
        ("b", "2"),
        ("c", "1"),
    )
    async with engine.begin() as connection:
        for index, owner in enumerate(owners, start=1):
            await append(connection, UUID(int=index), 1, 31 + index, (owner,))

    start = await snapshot(engine)
    previous = await export_inventory(
        engine, start.heads.cut, tmp_path / "previous", page_size=3
    )
    verify_files(previous, start)

    async with engine.begin() as connection:
        for index in (1, 3, 5):
            await append(
                connection, UUID(int=index), 32 + index, 40, (owners[index - 1],)
            )

    final = await snapshot(engine)
    for mode in ("full", "incremental", "composite"):
        result = await export_inventory(
            engine,
            final.heads.cut,
            tmp_path / mode,
            previous=previous,
            page_size=3,
            rebuild=mode == "full",
            ordered_scan=mode != "composite",
        )
        verify_files(result, final)


async def test_full_scan_rejects_an_entry_without_a_sequence(
    inventory_engine: AsyncEngine, tmp_path: Path
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 1, 3, (("history", "1"),))
        await connection.execute(delete(EventSequenceModel))

    target = tmp_path / "invalid"
    with pytest.raises(AssertionError, match="Unexpected row"):
        await export_inventory(engine, await timestamp(engine), target, page_size=2)

    assert not target.exists()
