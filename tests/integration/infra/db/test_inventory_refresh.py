import errno
from dataclasses import replace
from pathlib import Path
from tempfile import SpooledTemporaryFile
from unittest.mock import patch
from uuid import UUID

import pytest
from httpx2 import HTTPStatusError, Response
from sqlalchemy import insert, select, update
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.db.models.event_store import (
    DomainEventModel,
    EventSequenceEntryModel,
    EventSequenceModel,
)
from tests.factories.block_history import append, timestamp
from tests.factories.changefeed import object_keys
from tests.factories.inventory_checkpoint import (
    InvalidCheckpoint,
    inventory_directory,
    read_checkpoint,
)
from tests.factories.inventory_cost.metrics import transfer
from tests.factories.inventory_refresh import InventoryRefresher, RefreshStatus
from tests.factories.paged_inventory import export_inventory
from tests.factories.s3_inventory import publish, restore_inventory, storage


async def test_first_event_after_two_empty_files(
    inventory_engine: AsyncEngine,
    inventory_archive: tuple[str, str],
    tmp_path: Path,
) -> None:
    engine = inventory_engine
    empty = await export_inventory(engine, await timestamp(engine), tmp_path / "empty")
    endpoint, checkpoint = inventory_archive
    async with storage(endpoint) as client:
        await publish(client, empty, checkpoint, initialize=True)
        worker = InventoryRefresher(engine=engine, client=client, checkpoint=checkpoint)
        assert await worker.refresh(await timestamp(engine)) == RefreshStatus.ADVANCED
        assert await worker.refresh(await timestamp(engine)) == RefreshStatus.ADVANCED
        assert len(await object_keys(client)) == 2

        async with engine.begin() as connection:
            await append(connection, UUID(int=1), 1, 1, (("history", "1"),))

        cut = await timestamp(engine)
        assert await worker.refresh(cut) == RefreshStatus.PUBLISHED
        expected = await export_inventory(engine, cut, tmp_path / "expected")
        restored = await restore_inventory(client, checkpoint, tmp_path / "next")
        assert restored == replace(expected, directory=restored.directory)
        assert len(await object_keys(client)) == 4


async def test_empty_refresh_reuses_files_and_restores_after_restart(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    tmp_path: Path,
) -> None:
    worker = inventory_refresher
    client = worker.client
    endpoint, checkpoint = inventory_archive
    initial, _ = await read_checkpoint(client, checkpoint)
    keys = await object_keys(client)
    responses = []

    async def record(response: Response) -> None:
        responses.append(response)

    for warm in (False, True, True):
        before, previous = await read_checkpoint(client, checkpoint)
        cut = await timestamp(worker.engine)
        responses.clear()
        client.event_hooks["response"].append(record)
        status = await worker.refresh(cut, page_size=1)
        client.event_hooks["response"].remove(record)
        assert status == RefreshStatus.ADVANCED

        traffic = transfer(responses)
        assert (traffic.gets, traffic.puts, traffic.not_modified) == (
            3,
            1,
            2 if warm else 0,
        )
        assert str(responses[-1].request.url) == checkpoint
        assert responses[-1].request.headers["if-match"] == previous.headers["etag"]

        after, current = await read_checkpoint(client, checkpoint)
        assert after == replace(initial, cut=cut)
        assert after.cut > before.cut
        assert previous.headers["etag"] != current.headers["etag"]
        assert await object_keys(client) == keys

        if warm:
            assert traffic.downloaded == len(previous.content)
        else:
            assert traffic.downloaded > len(previous.content)

    async with storage(endpoint) as fresh:
        restarted = InventoryRefresher(
            engine=worker.engine, client=fresh, checkpoint=checkpoint
        )
        responses.clear()
        fresh.event_hooks["response"].append(record)
        cut = await timestamp(worker.engine)
        assert await restarted.refresh(cut) == RefreshStatus.ADVANCED
        fresh.event_hooks["response"].remove(record)
        assert transfer(responses).not_modified == 0

        restored = await restore_inventory(fresh, checkpoint, tmp_path / "restored")
        expected = await export_inventory(worker.engine, cut, tmp_path / "expected")
        assert restored == replace(expected, directory=restored.directory)

        assert await restarted.refresh(cut) == RefreshStatus.CURRENT
        with pytest.raises(InvalidCheckpoint, match="newer inventory cut"):
            await restarted.refresh(initial.cut)
        with pytest.raises(InvalidCheckpoint, match="newer inventory cut"):
            await restarted.refresh(cut, rebuild=True)

        assert await object_keys(fresh) == keys


@pytest.mark.parametrize("change", ["stream", "empty", "sequence", "resize"])
async def test_changed_heads_or_layout_use_normal_publication(
    inventory_refresher: InventoryRefresher,
    tmp_path: Path,
    change: str,
) -> None:
    worker = inventory_refresher
    engine = worker.engine
    assert await worker.refresh(await timestamp(engine)) == RefreshStatus.ADVANCED
    previous, _ = await read_checkpoint(worker.client, worker.checkpoint)

    async with engine.begin() as connection:
        if change == "stream":
            await append(connection, UUID(int=1), 36, 36, (("history", "1"),))
        elif change == "empty":
            await append(connection, UUID(int=3), 1, 0, ())
        elif change == "sequence":
            await connection.execute(
                insert(EventSequenceModel).values(
                    sequence_name="history", sequence_key="2", last_position=1
                )
            )
            event = (
                select(DomainEventModel.event_id)
                .where(DomainEventModel.aggregate_version == 1)
                .scalar_subquery()
            )
            await connection.execute(
                insert(EventSequenceEntryModel).values(
                    id=UUID(int=42),
                    domain_event_id=event,
                    sequence_name="history",
                    sequence_key="2",
                    position=1,
                    recorded_at=select(DomainEventModel.recorded_at)
                    .limit(1)
                    .scalar_subquery(),
                )
            )

    size = 64 if change == "resize" else 32
    cut = await timestamp(engine)
    status = await worker.refresh(cut, page_size=1, block_size=size)
    assert status == RefreshStatus.PUBLISHED
    current, _ = await read_checkpoint(worker.client, worker.checkpoint)
    assert current.generation != previous.generation
    assert current.layout_revision == (1 if change == "resize" else 0)

    later = await timestamp(engine)
    assert await worker.refresh(later, page_size=2) == RefreshStatus.ADVANCED
    assert (await read_checkpoint(worker.client, worker.checkpoint))[0] == replace(
        current, cut=later
    )

    restored = await restore_inventory(
        worker.client, worker.checkpoint, tmp_path / "result"
    )
    expected = await export_inventory(
        engine, later, tmp_path / "expected", block_size=size
    )
    assert restored == replace(expected, directory=restored.directory)


@pytest.mark.parametrize("name", ["heads", "blocks"])
@pytest.mark.parametrize("deleted", [False, True])
async def test_cached_tags_cannot_hide_missing_or_corrupted_files(
    inventory_refresher: InventoryRefresher, name: str, deleted: bool
) -> None:
    worker = inventory_refresher
    assert (
        await worker.refresh(await timestamp(worker.engine)) == RefreshStatus.ADVANCED
    )
    pointer, response = await read_checkpoint(worker.client, worker.checkpoint)
    key = f"{inventory_directory(pointer)}/{name}"
    cut = await timestamp(worker.engine)

    if deleted:
        (await worker.client.delete(key)).raise_for_status()
        with pytest.raises(HTTPStatusError) as error:
            await worker.refresh(cut)
        assert error.value.response.status_code == 404
    else:
        (await worker.client.put(key, content=b"broken")).raise_for_status()
        with pytest.raises(AssertionError, match="Remote inventory damaged"):
            await worker.refresh(cut)

    assert (await worker.client.get(worker.checkpoint)).content == response.content


async def test_full_temporary_disk_does_not_advance_the_cut(
    inventory_refresher: InventoryRefresher,
) -> None:
    worker = inventory_refresher
    assert (
        await worker.refresh(await timestamp(worker.engine)) == RefreshStatus.ADVANCED
    )
    pointer, response = await read_checkpoint(worker.client, worker.checkpoint)
    keys = await object_keys(worker.client)
    cut = await timestamp(worker.engine)

    with (
        patch("tests.factories.inventory_pages.HEAD_BUFFER_BYTES", 1),
        patch.object(
            SpooledTemporaryFile,
            "rollover",
            side_effect=OSError(errno.ENOSPC, "No temporary space"),
        ),
        pytest.raises(OSError) as failure,
    ):
        await worker.refresh(cut)

    assert failure.value.errno == errno.ENOSPC
    assert (await worker.client.get(worker.checkpoint)).content == response.content
    assert await object_keys(worker.client) == keys

    assert await worker.refresh(cut) == RefreshStatus.ADVANCED
    current, _ = await read_checkpoint(worker.client, worker.checkpoint)
    assert current == replace(pointer, cut=cut)


async def test_explicit_rebuild_still_checks_closed_blocks(
    inventory_refresher: InventoryRefresher,
) -> None:
    worker = inventory_refresher
    assert (
        await worker.refresh(await timestamp(worker.engine)) == RefreshStatus.ADVANCED
    )

    async with worker.engine.begin() as connection:
        await connection.execute(
            update(DomainEventModel)
            .where(DomainEventModel.aggregate_version == 17)
            .values(payload={"corrupted": True})
        )

    assert (
        await worker.refresh(await timestamp(worker.engine)) == RefreshStatus.ADVANCED
    )
    committed = await worker.client.get(worker.checkpoint)

    with pytest.raises(AssertionError, match="History changed"):
        await worker.refresh(await timestamp(worker.engine), rebuild=True)

    assert (await worker.client.get(worker.checkpoint)).content == committed.content
