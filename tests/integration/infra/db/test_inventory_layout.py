from dataclasses import replace
from datetime import timedelta
from hashlib import sha256
from itertools import batched
from pathlib import Path
from uuid import UUID

import pytest
from httpx2 import ReadTimeout, Request, Response
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.models.event_store import DomainEventModel, EventSequenceEntryModel
from tests.factories.block_history import append, timestamp
from tests.factories.changefeed import TABLES, object_keys
from tests.factories.inventory_checkpoint import InvalidCheckpoint, read_checkpoint
from tests.factories.inventory_cleanup import collect_inventory
from tests.factories.inventory_pages import encode
from tests.factories.paged_inventory import Receipt, export_inventory, records
from tests.factories.s3_inventory import inventory, publish, restore_inventory, storage

STREAM = UUID(int=1)
SEQUENCE = ("member-history", "1")


async def verify_blocks(
    engine: AsyncEngine, receipt: Receipt, starts: list[int]
) -> None:
    _, events, _, entries = TABLES
    expected = []

    async with engine.begin() as connection:
        await connection.exec_driver_sql(
            f"SET TRANSACTION AS OF SYSTEM TIME {receipt.cut}"
        )
        for table, owner, position in (
            (events, (str(STREAM),), events.c.aggregate_version),
            (entries, SEQUENCE, entries.c.position),
        ):
            statement = select(table).order_by(position)
            rows = (await connection.execute(statement)).mappings()
            groups = batched(rows, receipt.size)

            for start, group in zip(starts, groups, strict=True):
                assert group[0][position] == start
                digest = sha256(b"".join(encode(dict(row)) for row in group))
                expected.append([[table.name, *owner], start, digest.hexdigest()])

    assert list(records(receipt, "blocks")) == expected


async def test_resize_rebuilds_both_tables_and_preserves_checkpoint_on_failure(
    inventory_engine: AsyncEngine, inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    engine = inventory_engine
    endpoint, checkpoint = inventory_archive

    async with engine.begin() as connection:
        await append(connection, STREAM, 1, 129, (SEQUENCE,))
        await append(connection, UUID(int=2), 1, 0, ())

    first = await export_inventory(engine, await timestamp(engine), tmp_path / "first")
    await verify_blocks(engine, first, [1, 33, 65, 97, 129])

    async with storage(endpoint) as client:
        await publish(client, first, checkpoint, initialize=True)
        await collect_inventory(client, checkpoint, grace=timedelta(hours=1))
        original, response = await read_checkpoint(client, checkpoint)
        assert original.cleanup is not None

    cut = await timestamp(engine)
    resized = await export_inventory(
        engine,
        cut,
        tmp_path / "resized",
        previous=first,
        block_size=64,
        page_size=7,
        batch_size=1,
    )
    await verify_blocks(engine, resized, [1, 65, 129])
    assert resized.heads == first.heads
    assert resized.blocks != first.blocks
    assert resized.layout_revision == 1

    rebuilt = await export_inventory(engine, cut, tmp_path / "full", block_size=64)
    assert resized == replace(rebuilt, directory=resized.directory)

    async def interrupt(result: Response) -> None:
        if result.request.url.path.endswith("/heads"):
            result.raise_for_status()
            raise ReadTimeout("Lost upload acknowledgement")

    async with storage(endpoint) as writer:
        writer.event_hooks["response"].append(interrupt)
        with pytest.raises(ReadTimeout):
            await publish(writer, resized, checkpoint)

    async with storage(endpoint) as client:
        assert (await client.get(checkpoint)).content == response.content
        assert len(await object_keys(client)) == 3
        old = await restore_inventory(client, checkpoint, tmp_path / "old")
        assert old == replace(first, directory=old.directory)

        await publish(client, resized, checkpoint)
        current, _ = await read_checkpoint(client, checkpoint)
        assert current.generation != original.generation
        assert current.cleanup == original.cleanup
        assert current.format_version == 2
        assert current.upload_epoch == original.cleanup.open_epoch

        await publish(client, resized, checkpoint)
        assert (await read_checkpoint(client, checkpoint))[0] == current
        base = await restore_inventory(client, checkpoint, tmp_path / "new")
        assert base == replace(resized, directory=base.directory)

    async with engine.begin() as connection:
        await append(connection, STREAM, 130, 195, (SEQUENCE,))

    next_cut = await timestamp(engine)
    extended = await export_inventory(
        engine, next_cut, tmp_path / "extended", previous=base, page_size=5
    )
    await verify_blocks(engine, extended, [1, 65, 129, 193])
    full = await export_inventory(engine, next_cut, tmp_path / "check", block_size=64)
    assert extended == replace(full, directory=extended.directory)

    async with storage(endpoint) as client:
        await publish(client, extended, checkpoint)
        restored = await restore_inventory(client, checkpoint, tmp_path / "restored")
        assert restored == replace(extended, directory=restored.directory)

        final_cut = await timestamp(engine)
        back = await export_inventory(
            engine, final_cut, tmp_path / "back", previous=restored, block_size=32
        )
        await verify_blocks(engine, back, [1, 33, 65, 97, 129, 161, 193])
        original_size = await export_inventory(engine, final_cut, tmp_path / "check32")
        assert back == replace(
            original_size, directory=back.directory, layout_revision=2
        )
        await publish(client, back, checkpoint)
        final, _ = await read_checkpoint(client, checkpoint)
        assert (final.size, final.layout_revision) == (32, 2)
        assert final.format_version == 2

        with pytest.raises(AssertionError, match="Conflicting inventory"):
            await publish(client, original_size, checkpoint)

        assert (await read_checkpoint(client, checkpoint))[0] == final

        checked = await export_inventory(
            engine,
            await timestamp(engine),
            tmp_path / "verified",
            previous=back,
            rebuild=True,
        )
        assert (checked.size, checked.layout_revision) == (32, 2)
        assert checked.blocks == back.blocks
        await publish(client, checked, checkpoint)
        verified, _ = await read_checkpoint(client, checkpoint)
        assert verified.cut == checked.cut
        assert verified.layout_revision == final.layout_revision


@pytest.mark.parametrize(("size", "rebuild"), [(64, False), (32, True)])
async def test_rebuild_checks_unchanged_closed_blocks(
    inventory_engine: AsyncEngine, tmp_path: Path, size: int, rebuild: bool
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, STREAM, 1, 129, (SEQUENCE,))

    first = await export_inventory(engine, await timestamp(engine), tmp_path / "first")
    async with engine.begin() as connection:
        await connection.execute(
            delete(EventSequenceEntryModel).where(
                EventSequenceEntryModel.position == 17
            )
        )

    target = tmp_path / "resized"
    before = set(tmp_path.iterdir())
    with pytest.raises(AssertionError, match="History gap"):
        await export_inventory(
            engine,
            await timestamp(engine),
            target,
            previous=first,
            block_size=size,
            rebuild=rebuild,
        )

    assert set(tmp_path.iterdir()) == before
    await verify_blocks(engine, first, [1, 33, 65, 97, 129])


@pytest.mark.parametrize(
    ("position", "size", "rebuild"),
    [(17, 32, True), (17, 64, False), (35, 32, True), (35, 16, False), (35, 32, False)],
)
async def test_rescan_rejects_rewritten_events_without_a_version_gap(
    inventory_engine: AsyncEngine,
    tmp_path: Path,
    position: int,
    size: int,
    rebuild: bool,
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, STREAM, 1, 35, (SEQUENCE,))

    original = await export_inventory(engine, await timestamp(engine), tmp_path / "old")

    async with engine.begin() as connection:
        await connection.execute(
            update(DomainEventModel)
            .where(DomainEventModel.aggregate_version == position)
            .values(payload={"edited": True})
        )
        await append(connection, STREAM, 36, 65, (SEQUENCE,))

    target = tmp_path / "untrusted"
    with pytest.raises(AssertionError, match="History changed"):
        await export_inventory(
            engine,
            await timestamp(engine),
            target,
            previous=original,
            block_size=size,
            rebuild=rebuild,
            page_size=7,
        )

    assert not target.exists()
    await verify_blocks(engine, original, [1, 33])


async def test_rescan_rejects_a_replaced_sequence_entry(
    inventory_engine: AsyncEngine, tmp_path: Path
) -> None:
    engine = inventory_engine
    async with engine.begin() as connection:
        await append(connection, STREAM, 1, 35, (SEQUENCE,))

    original = await export_inventory(engine, await timestamp(engine), tmp_path / "old")

    async with engine.begin() as connection:
        await connection.execute(
            update(EventSequenceEntryModel)
            .where(EventSequenceEntryModel.position == 17)
            .values(id=UUID(int=42))
        )

    target = tmp_path / "untrusted"
    with pytest.raises(AssertionError, match="History changed"):
        await export_inventory(
            engine, await timestamp(engine), target, previous=original, rebuild=True
        )

    assert not target.exists()


@pytest.mark.parametrize("return_to_original_size", [False, True])
@pytest.mark.parametrize("competing_resize", [False, True])
async def test_delayed_writer_cannot_undo_layout_change(
    inventory_archive: tuple[str, str],
    tmp_path: Path,
    return_to_original_size: bool,
    competing_resize: bool,
) -> None:
    endpoint, checkpoint = inventory_archive
    first = inventory(tmp_path / "first", 1)
    resized = replace(inventory(tmp_path / "resized", 2), size=64, layout_revision=1)
    back = replace(inventory(tmp_path / "back", 3), layout_revision=2)
    delayed = inventory(tmp_path / "delayed", 4)
    if competing_resize:
        delayed = replace(delayed, size=128, layout_revision=1)

    expected = back if return_to_original_size else resized

    async with storage(endpoint) as fast, storage(endpoint) as slow:
        await publish(fast, first, checkpoint, initialize=True)

        async def change_layout(request: Request) -> None:
            if request.method == "PUT" and str(request.url) == checkpoint:
                slow.event_hooks["request"].remove(change_layout)
                await publish(fast, resized, checkpoint)
                if return_to_original_size:
                    await publish(fast, back, checkpoint)

        slow.event_hooks["request"].append(change_layout)
        with pytest.raises(InvalidCheckpoint, match="Unexpected layout revision"):
            await publish(slow, delayed, checkpoint)

        result = await restore_inventory(fast, checkpoint, tmp_path / "result")
        assert result == replace(expected, directory=result.directory)
