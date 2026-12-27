import asyncio
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import pytest
from msgspec import json
from sqlalchemy import delete, update
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import QueuePool

from src.infra.adapters.archive.inventory.exception import (
    InventoryHistoryGapException,
    InventoryLimitExceededException,
)
from src.infra.adapters.archive.inventory.files import InventoryFile
from src.infra.adapters.archive.settings import InventorySettings
from src.infra.db.models.event_store import (
    AggregateStreamModel,
    DomainEventModel,
    EventSequenceEntryModel,
    EventSequenceModel,
)
from tests.factories.block_history import append, timestamp
from tests.factories.inventory_builder import inventory_builder
from tests.factories.paged_inventory import export_inventory


@pytest.mark.parametrize(
    ("page_size", "block_size"),
    [(1, 32), (7, 16), (64, 32)],
)
async def test_files_match_prototype(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
    page_size: int,
    block_size: int,
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, UUID(int=3), 1, 0, ())
        await append(connection, UUID(int=5), 1, 32, (("a", "2"),))
        await append(connection, UUID(int=1), 1, 35, (("a", "1"), ("b", "1")))
        await connection.execute(
            update(DomainEventModel)
            .where(DomainEventModel.aggregate_version == 2)
            .values(payload={"тест": [True, None, "строка"], "nested": {"a": 2}})
        )

    cut = await timestamp(engine)
    expected = await export_inventory(
        engine, cut, tmp_path / "reference", page_size=11, block_size=block_size
    )
    target = tmp_path / "inventory"
    builder = inventory_builder(
        engine,
        InventorySettings(page_size=page_size, block_size=block_size),
    )

    receipt = await builder.build(target, cut=cut)

    assert receipt.cut == expected.cut
    assert receipt.size == expected.size
    assert receipt.layout_revision == expected.layout_revision
    assert receipt.heads == expected.heads
    assert receipt.blocks == expected.blocks
    assert {file.name for file in target.iterdir()} == {
        "heads",
        "blocks",
        "receipt.json",
    }
    assert (target / "receipt.json").read_bytes() == json.encode(receipt) + b"\n"

    for name in ("heads", "blocks"):
        assert (target / name).read_bytes() == (expected.directory / name).read_bytes()

    assert (target / "heads").stat().st_size == receipt.heads_bytes
    assert (target / "blocks").stat().st_size == receipt.blocks_bytes


@pytest.mark.parametrize("isolation", ["SERIALIZABLE", "READ COMMITTED"])
async def test_concurrent_append_keeps_one_cut_and_releases_connection(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
    isolation: str,
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 1, 33, (("history", "1"),))
        await append(connection, UUID(int=3), 1, 1, (("history", "3"),))

    builder = inventory_builder(
        engine,
        InventorySettings(page_size=1, buffer_bytes=1),
        isolation=isolation,
    )
    destination = tmp_path / "initial"
    pool = engine.pool
    assert isinstance(pool, QueuePool)

    original = InventoryFile._write
    paused = asyncio.Event()
    release = asyncio.Event()

    async def pause(file: InventoryFile, data: bytes) -> None:
        await original(file, data)
        if not paused.is_set():
            paused.set()
            await release.wait()

    with patch.object(InventoryFile, "_write", pause):
        async with asyncio.timeout(30), asyncio.TaskGroup() as tasks:
            exporting = tasks.create_task(builder.build(destination))
            await paused.wait()

            assert not destination.exists()
            assert pool.checkedout() == 0

            async with engine.begin() as connection:
                await append(connection, UUID(int=1), 34, 36, (("history", "1"),))
                await append(connection, UUID(int=2), 1, 1, (("history", "2"),))

            release.set()
            receipt = await exporting

    expected = await export_inventory(engine, receipt.cut, tmp_path / "reference")
    assert receipt.heads == expected.heads
    assert receipt.blocks == expected.blocks

    current = await builder.build(tmp_path / "current")
    assert current.cut > receipt.cut
    assert current.heads != receipt.heads
    assert current.blocks != receipt.blocks


async def test_byte_limited_pages_continue_from_the_last_accepted_key(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        for index in range(1, 6):
            await append(
                connection,
                UUID(int=index),
                1,
                4,
                (("first", str(index)), ("second", str(index))),
            )

        await connection.execute(
            update(DomainEventModel).values(payload={"content": "a" * 550})
        )

    physical = int(await timestamp(engine))
    cut = Decimal(f"{physical}.0000000001")
    expected = await export_inventory(engine, cut, tmp_path / "reference")
    builder = inventory_builder(
        engine,
        InventorySettings(page_size=64, max_page_bytes=1024),
    )

    target = tmp_path / "limited"
    receipt = await builder.build(target, cut=cut)

    assert receipt.cut == cut
    assert receipt.heads == expected.heads
    assert receipt.blocks == expected.blocks
    assert (target / "heads").read_bytes() == (
        expected.directory / "heads"
    ).read_bytes()
    assert (target / "blocks").read_bytes() == (
        expected.directory / "blocks"
    ).read_bytes()


async def test_full_scan_detects_changed_content_with_same_head(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 1, 65, ())

    builder = inventory_builder(engine, InventorySettings(page_size=5))
    initial = await builder.build(tmp_path / "initial")

    async with engine.begin() as connection:
        await connection.execute(
            update(DomainEventModel)
            .where(DomainEventModel.aggregate_version == 5)
            .values(payload={"changed": True})
        )

    repeated = await builder.build(tmp_path / "repeated", cut=initial.cut)
    current = await builder.build(tmp_path / "current")

    assert repeated == initial
    assert current.heads == initial.heads
    assert current.blocks != initial.blocks

    previous = (tmp_path / "initial" / "blocks").read_bytes().splitlines()
    actual = (tmp_path / "current" / "blocks").read_bytes().splitlines()
    assert len(previous) == len(actual) == 3
    assert previous[0] != actual[0]
    assert previous[1:] == actual[1:]


@pytest.mark.parametrize("damage", ["event", "position", "sequence", "tail", "extra"])
async def test_invalid_history_never_becomes_visible(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
    damage: str,
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 1, 4, (("history", "1"),))
        await append(connection, UUID(int=2), 1, 4, ())

        match damage:
            case "event":
                await connection.execute(
                    delete(DomainEventModel).where(
                        DomainEventModel.aggregate_id == UUID(int=2),
                        DomainEventModel.aggregate_version == 2,
                    )
                )
            case "position":
                await connection.execute(
                    delete(EventSequenceEntryModel).where(
                        EventSequenceEntryModel.position == 3
                    )
                )
            case "sequence":
                await connection.execute(delete(EventSequenceModel))
            case "tail":
                await connection.execute(
                    update(EventSequenceModel).values(last_position=5)
                )
            case "extra":
                await connection.execute(
                    update(AggregateStreamModel)
                    .where(AggregateStreamModel.aggregate_id == UUID(int=2))
                    .values(current_version=3)
                )

    builder = inventory_builder(engine, InventorySettings(page_size=2))
    before = set(tmp_path.iterdir())

    with pytest.raises(InventoryHistoryGapException):
        await builder.build(tmp_path / "invalid")

    assert set(tmp_path.iterdir()) == before


async def test_empty_event_store_and_page_limit(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
) -> None:
    engine = inventory_engine
    builder = inventory_builder(engine, InventorySettings(max_page_bytes=1))

    empty = await builder.build(tmp_path / "empty")
    assert empty.heads_bytes == empty.blocks_bytes == 0
    assert empty.heads == empty.blocks == sha256(b"").hexdigest()

    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 1, 1, ())

    before = set(tmp_path.iterdir())
    with pytest.raises(InventoryLimitExceededException) as failure:
        await builder.build(tmp_path / "limited")

    assert failure.value.part == "aggregate_streams"
    assert set(tmp_path.iterdir()) == before
