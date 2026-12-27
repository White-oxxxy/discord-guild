from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import delete, update
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.archive.inventory.exception import InventoryComparisonException
from src.infra.adapters.archive.inventory.receipt import version_of
from src.infra.adapters.archive.settings import InventorySettings
from src.infra.db.models.event_store import (
    AggregateStreamModel,
    DomainEventModel,
    EventSequenceEntryModel,
    EventSequenceModel,
)
from tests.factories.block_history import append
from tests.factories.inventory_builder import inventory_builder, save_receipt
from tests.factories.paged_inventory import export_inventory


async def test_reblock_while_appending_and_inserting_new_owners(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
) -> None:
    engine = inventory_engine
    stream = UUID(int=3)
    sequences = (("history", "2"), ("roles", "2"))

    async with engine.begin() as connection:
        await append(connection, stream, 1, 65, sequences)
        await append(connection, UUID(int=5), 1, 32, (("history", "5"),))
        await append(connection, UUID(int=7), 1, 0, ())

    initial = inventory_builder(engine, InventorySettings(page_size=7))
    directory = tmp_path / "initial"
    first = await initial.build(directory)
    previous = save_receipt(directory, first)

    async with engine.begin() as connection:
        await append(connection, stream, 66, 100, sequences)
        await append(connection, UUID(int=2), 1, 3, (("history", "10"),))
        await append(connection, UUID(int=4), 1, 1, (("history", "4"),))
        await append(connection, UUID(int=8), 1, 2, (("roles", "8"),))

    larger = inventory_builder(
        engine,
        InventorySettings(block_size=64, page_size=11, buffer_bytes=43),
        isolation="READ COMMITTED",
    )
    expanded = tmp_path / "expanded"
    second = await larger.build(expanded, previous=previous)
    expected = await export_inventory(
        engine, second.cut, tmp_path / "reference-64", block_size=64
    )

    assert second.compared_to == version_of(first)
    assert second.stream_origins != first.stream_origins
    assert (second.size, second.layout_revision) == (64, 1)
    assert (second.heads, second.blocks) == (expected.heads, expected.blocks)

    async with engine.begin() as connection:
        await append(connection, stream, 101, 132, sequences)

    restored = tmp_path / "restored"
    third = await initial.build(restored, previous=save_receipt(expanded, second))
    expected = await export_inventory(engine, third.cut, tmp_path / "reference-32")

    assert third.compared_to == version_of(second)
    assert third.stream_origins == second.stream_origins
    assert (third.size, third.layout_revision) == (32, 2)
    assert (third.heads, third.blocks) == (expected.heads, expected.blocks)

    replay = await initial.build(
        tmp_path / "replay",
        previous=save_receipt(restored, third),
        cut=third.cut,
    )

    assert replay.compared_to == version_of(third)
    assert version_of(replay) == version_of(third)
    assert replay.heads_bytes == third.heads_bytes
    assert replay.blocks_bytes == third.blocks_bytes


@pytest.mark.parametrize(("old_size", "size"), [(3, 5), (5, 3)])
async def test_old_boundaries_can_cross_multiple_new_blocks(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
    old_size: int,
    size: int,
) -> None:
    engine = inventory_engine
    stream = UUID(int=1)
    sequences = (("history", "1"),)

    async with engine.begin() as connection:
        await append(connection, stream, 1, 23, sequences)

    builder = inventory_builder(engine, InventorySettings(block_size=old_size))
    directory = tmp_path / "initial"
    previous = save_receipt(directory, await builder.build(directory))

    async with engine.begin() as connection:
        await append(connection, stream, 24, 31, sequences)

    changed = inventory_builder(engine, InventorySettings(block_size=size, page_size=4))
    current = await changed.build(tmp_path / "changed", previous=previous)
    reference = await export_inventory(
        engine, current.cut, tmp_path / "reference", block_size=size
    )

    assert current.layout_revision == 2
    assert current.heads == reference.heads
    assert current.blocks == reference.blocks


async def test_append_cannot_hide_a_changed_stream_creation_time(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
) -> None:
    engine = inventory_engine
    stream = UUID(int=1)

    async with engine.begin() as connection:
        await append(connection, stream, 1, 3, ())

    builder = inventory_builder(engine, InventorySettings())
    directory = tmp_path / "initial"
    previous = save_receipt(directory, await builder.build(directory))

    async with engine.begin() as connection:
        await append(connection, stream, 4, 5, ())
        await connection.execute(
            update(AggregateStreamModel)
            .where(AggregateStreamModel.aggregate_id == stream)
            .values(created_at=datetime(2024, 1, 1, tzinfo=UTC))
        )

    with pytest.raises(InventoryComparisonException) as failure:
        await builder.build(tmp_path / "invalid", previous=previous)

    assert failure.value.part == "stream_origins"
    assert not (tmp_path / "invalid").exists()


@pytest.mark.parametrize(
    ("target", "position", "size"),
    [
        ("event", 7, 32),
        ("event", 35, 32),
        ("event", 7, 64),
        ("event", 35, 16),
        ("entry", 5, 16),
        ("entry", 35, 64),
    ],
)
async def test_changed_history_cannot_be_hidden_by_new_tail(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
    target: str,
    position: int,
    size: int,
) -> None:
    engine = inventory_engine
    stream = UUID(int=1)
    sequences = (("history", "1"),)

    async with engine.begin() as connection:
        await append(connection, stream, 1, 35, sequences)

    initial = inventory_builder(engine, InventorySettings())
    directory = tmp_path / "initial"
    receipt = await initial.build(directory)
    previous = save_receipt(directory, receipt)

    async with engine.begin() as connection:
        await append(connection, stream, 36, 67, sequences)

        if target == "event":
            await connection.execute(
                update(DomainEventModel)
                .where(DomainEventModel.aggregate_version == position)
                .values(payload={"changed": True})
            )
        else:
            await connection.execute(
                update(EventSequenceEntryModel)
                .where(EventSequenceEntryModel.position == position)
                .values(id=uuid4())
            )

    current = inventory_builder(engine, InventorySettings(block_size=size, page_size=9))
    before = set(tmp_path.iterdir())

    with pytest.raises(InventoryComparisonException) as failure:
        await current.build(tmp_path / "invalid", previous=previous)

    assert failure.value.part == "blocks"
    assert set(tmp_path.iterdir()) == before

    replay = await initial.build(
        tmp_path / "original", previous=previous, cut=receipt.cut
    )
    assert version_of(replay) == version_of(receipt)


@pytest.mark.parametrize(
    "change",
    ["stream", "empty", "sequence", "key", "type", "metadata", "version", "position"],
)
async def test_consistent_snapshot_can_still_lose_history(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
    change: str,
) -> None:
    engine = inventory_engine
    stream = UUID(int=1)

    async with engine.begin() as connection:
        await append(connection, stream, 1, 4, ())
        await append(connection, UUID(int=2), 1, 0, ())
        await append(connection, UUID(int=3), 1, 4, (("history", "3"),))

    builder = inventory_builder(engine, InventorySettings(page_size=2))
    directory = tmp_path / "initial"
    previous = save_receipt(directory, await builder.build(directory))

    async with engine.begin() as connection:
        header = AggregateStreamModel
        events = DomainEventModel
        entries = EventSequenceEntryModel
        changed = update(header).where(header.aggregate_id == stream)

        match change:
            case "stream":
                await connection.execute(
                    delete(events).where(events.aggregate_id == stream)
                )
                await connection.execute(
                    delete(header).where(header.aggregate_id == stream)
                )

            case "empty":
                await connection.execute(
                    delete(header).where(header.aggregate_id == UUID(int=2))
                )

            case "sequence":
                await connection.execute(delete(entries))
                await connection.execute(delete(EventSequenceModel))

            case "key":
                await connection.execute(changed.values(stream_key="another-key"))

            case "type":
                await connection.execute(changed.values(aggregate_type="Other"))

            case "metadata":
                await connection.execute(changed.values(current_version=4))

            case "version":
                await connection.execute(
                    delete(events).where(
                        events.aggregate_id == stream, events.aggregate_version == 4
                    )
                )
                await connection.execute(changed.values(current_version=3))

            case "position":
                await connection.execute(delete(entries).where(entries.position == 4))
                await connection.execute(
                    update(EventSequenceModel).values(last_position=3)
                )

    current = await builder.build(tmp_path / "unchecked")
    assert current.compared_to is None
    before = set(tmp_path.iterdir())

    with pytest.raises(InventoryComparisonException) as failure:
        await builder.build(tmp_path / "checked", previous=previous, cut=current.cut)

    assert failure.value.part == "heads"
    assert set(tmp_path.iterdir()) == before
