import asyncio
import os
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import pytest
from httpx2 import AsyncClient, ConnectError, ReadTimeout, Request, Response

from tests.factories.block_history import append, timestamp
from tests.factories.changefeed import object_keys
from tests.factories.inventory_checkpoint import (
    Checkpoint,
    InventoryOwnershipLost,
    encode_checkpoint,
    match_checkpoint,
    read_checkpoint,
)
from tests.factories.inventory_cleanup import CleanupStatus, collect_inventory
from tests.factories.inventory_interruption import interrupt_owner
from tests.factories.inventory_ownership import assign_writer
from tests.factories.inventory_refresh import InventoryRefresher
from tests.factories.inventory_writer import InventoryWriter, WriterStatus
from tests.factories.paged_inventory import export_inventory
from tests.factories.s3_inventory import inventory, publish, restore_inventory, storage


@pytest.mark.parametrize("stop_after", ["blocks", "latest.json"])
async def test_new_process_can_resume_only_after_explicit_handoff(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    tmp_path: Path,
    stop_after: str,
) -> None:
    engine = inventory_refresher.engine
    reader = inventory_refresher.client
    endpoint, checkpoint = inventory_archive
    initial, _ = await read_checkpoint(reader, checkpoint)
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 36, 36, (("history", "1"),))

    target = await timestamp(engine)
    await interrupt_owner(
        database=engine.url,
        endpoint=endpoint,
        checkpoint=checkpoint,
        target=target,
        stop_after=stop_after,
        folder=tmp_path,
    )

    interrupted, _ = await read_checkpoint(reader, checkpoint)
    assert interrupted.writer_id is not None
    if stop_after == "blocks":
        assert interrupted == replace(
            initial, format_version=3, writer_id=interrupted.writer_id
        )
    else:
        assert interrupted.cut == interrupted.last_full_cut == target
        assert interrupted.generation != initial.generation

    with pytest.raises(InventoryOwnershipLost):
        await InventoryWriter.start(engine=engine, client=reader, checkpoint=checkpoint)

    successor = await InventoryWriter.start(
        engine=engine,
        client=reader,
        checkpoint=checkpoint,
        previous=interrupted.writer_id,
    )
    assert successor.writer_id != interrupted.writer_id
    assert await successor.run_once() == WriterStatus.WAITING_FOR_CUT

    resumed = await timestamp(engine)
    successor.request(resumed)
    assert await successor.run_once() == WriterStatus.VERIFIED
    latest, _ = await read_checkpoint(reader, checkpoint)
    assert latest.cut == latest.last_full_cut == resumed
    assert latest.writer_id == successor.writer_id

    restored = await restore_inventory(reader, checkpoint, tmp_path / "restored")
    expected = await export_inventory(engine, resumed, tmp_path / "expected")
    assert restored == replace(expected, directory=restored.directory)


@pytest.mark.parametrize("old_version", [1, 2])
async def test_migration_fences_legacy_writes_and_preserves_readers(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    tmp_path: Path,
    old_version: int,
) -> None:
    old = inventory_refresher
    engine = old.engine
    endpoint, checkpoint = inventory_archive
    if old_version == 2:
        await old.refresh(await timestamp(engine), block_size=64)

    await collect_inventory(old.client, checkpoint, grace=timedelta(hours=1))
    original, stale = await read_checkpoint(old.client, checkpoint)
    assert original.format_version == old_version

    async with storage(endpoint) as client:
        writer = await InventoryWriter.start(
            engine=engine, client=client, checkpoint=checkpoint
        )
        current, response = await read_checkpoint(client, checkpoint)
        assert current == replace(
            original, writer_id=writer.writer_id, format_version=3
        )
        assert response.headers["etag"] != stale.headers["etag"]
        assert await writer.run_once() == WriterStatus.WAITING_FOR_CUT

        newer = await timestamp(engine)
        rejected = await old.client.put(
            checkpoint,
            content=encode_checkpoint(replace(original, cut=newer)),
            headers=match_checkpoint(stale),
        )
        assert rejected.status_code == 412

        with pytest.raises(InventoryOwnershipLost):
            await old.refresh(newer)

        standalone = await export_inventory(engine, newer, tmp_path / "standalone")
        with pytest.raises(InventoryOwnershipLost):
            await publish(old.client, standalone, checkpoint)

        assert (await old.client.get(checkpoint)).content == response.content
        writer.request(newer)
        assert await writer.run_once() == WriterStatus.VERIFIED
        active, _ = await read_checkpoint(old.client, checkpoint)
        assert active == replace(current, cut=newer, last_full_cut=newer)

        restored = await restore_inventory(
            old.client, checkpoint, tmp_path / "restored"
        )
        assert restored.blocks == original.blocks
        assert restored.heads == original.heads
        assert restored.layout_revision == original.layout_revision


@pytest.mark.skipif(
    os.getenv("GUILD_INVENTORY_COMPARISON") != "1",
    reason="Local inventory comparison only",
)
async def test_two_simultaneous_assignments_have_one_winner(
    inventory_archive: tuple[str, str], tmp_path: Path
) -> None:
    endpoint, checkpoint = inventory_archive
    ready = asyncio.Barrier(2)
    statuses: list[int] = []

    async def synchronize(request: Request) -> None:
        if request.method == "PUT":
            await ready.wait()

    async def record(response: Response) -> None:
        if response.request.method == "PUT":
            statuses.append(response.status_code)

    async def compete(client: AsyncClient, previous: UUID | None) -> Checkpoint | None:
        try:
            return await assign_writer(client, checkpoint, previous=previous)
        except InventoryOwnershipLost:
            return None

    async with storage(endpoint) as left, storage(endpoint) as right:
        await publish(
            left, inventory(tmp_path / "initial", 1), checkpoint, initialize=True
        )
        current, _ = await read_checkpoint(left, checkpoint)
        for client in (left, right):
            client.event_hooks["request"].append(synchronize)
            client.event_hooks["response"].append(record)

        for _ in range(30):
            statuses.clear()
            async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
                first = tasks.create_task(compete(left, current.writer_id))
                second = tasks.create_task(compete(right, current.writer_id))

            assigned, _ = await read_checkpoint(left, checkpoint)
            assert sorted(statuses) == [200, 412]
            assert assigned.writer_id != current.writer_id
            assert {first.result(), second.result()} == {None, assigned}
            current = assigned


async def test_handoff_retries_from_latest_completed_publication(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
) -> None:
    worker = inventory_refresher
    engine = worker.engine
    endpoint, checkpoint = inventory_archive
    owner = await InventoryWriter.start(
        engine=engine, client=worker.client, checkpoint=checkpoint
    )
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 36, 36, (("history", "1"),))

    cut = await timestamp(engine)
    owner.request(cut)
    committed = []
    async with storage(endpoint) as arriving:

        async def finish_before_rotation(request: Request) -> None:
            if request.method == "PUT":
                arriving.event_hooks["request"].remove(finish_before_rotation)
                assert await owner.run_once() == WriterStatus.VERIFIED
                committed.append((await read_checkpoint(worker.client, checkpoint))[0])

        arriving.event_hooks["request"].append(finish_before_rotation)
        successor = await InventoryWriter.start(
            engine=engine,
            client=arriving,
            checkpoint=checkpoint,
            previous=owner.writer_id,
        )
        current, _ = await read_checkpoint(arriving, checkpoint)
        assert current == replace(committed[0], writer_id=successor.writer_id)
        assert current.last_full_cut == current.cut == cut
        assert await successor.run_once() == WriterStatus.WAITING_FOR_CUT


@pytest.mark.parametrize("already_assigned", [False, True])
async def test_racing_assignments_cannot_steal_the_winning_token(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    already_assigned: bool,
) -> None:
    slow = inventory_refresher.client
    endpoint, checkpoint = inventory_archive
    previous = None
    if already_assigned:
        previous = (await assign_writer(slow, checkpoint, previous=None)).writer_id

    async with storage(endpoint) as fast:
        winners = []

        async def take_over(request: Request) -> None:
            if request.method == "PUT":
                slow.event_hooks["request"].remove(take_over)
                winners.append(await assign_writer(fast, checkpoint, previous=previous))

        slow.event_hooks["request"].append(take_over)
        with pytest.raises(InventoryOwnershipLost):
            await assign_writer(slow, checkpoint, previous=previous)

        with pytest.raises(InventoryOwnershipLost):
            await assign_writer(slow, checkpoint, previous=None)

        current, _ = await read_checkpoint(fast, checkpoint)
        assert winners == [current]
        assert current.writer_id is not None
        assert current.writer_id != previous


@pytest.mark.parametrize("changed", [False, True])
async def test_handoff_during_commit_fences_inflight_writer_and_reclaims_orphans(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    tmp_path: Path,
    changed: bool,
) -> None:
    engine = inventory_refresher.engine
    slow = inventory_refresher.client
    endpoint, checkpoint = inventory_archive
    writer = await InventoryWriter.start(
        engine=engine, client=slow, checkpoint=checkpoint
    )
    writer.request(await timestamp(engine))
    assert await writer.run_once() == WriterStatus.VERIFIED
    before, _ = await read_checkpoint(slow, checkpoint)

    if changed:
        async with engine.begin() as connection:
            await append(connection, UUID(int=1), 36, 36, (("history", "1"),))

    next_cut = await timestamp(engine)
    writer.request(next_cut, rebuild=True)

    async with storage(endpoint) as fast:
        owners: list[InventoryWriter] = []

        async def replace_owner(request: Request) -> None:
            if request.method != "PUT" or str(request.url) != checkpoint:
                return

            slow.event_hooks["request"].remove(replace_owner)
            owners.append(
                await InventoryWriter.start(
                    engine=engine,
                    client=fast,
                    checkpoint=checkpoint,
                    previous=writer.writer_id,
                )
            )

        slow.event_hooks["request"].append(replace_owner)
        with pytest.raises(InventoryOwnershipLost):
            await writer.run_once()

        with pytest.raises(InventoryOwnershipLost, match="retired"):
            writer.request(await timestamp(engine))
        with pytest.raises(InventoryOwnershipLost, match="retired"):
            await writer.run_once()

        (successor,) = owners
        elected, _ = await read_checkpoint(fast, checkpoint)
        assert elected == replace(before, writer_id=successor.writer_id)
        assert len(await object_keys(fast)) == (4 if changed else 2)

        successor.request(next_cut)
        assert await successor.run_once() == WriterStatus.VERIFIED
        active, _ = await read_checkpoint(fast, checkpoint)
        assert active.cut == active.last_full_cut == next_cut
        assert active.writer_id == successor.writer_id
        assert active.format_version == 3

        grace = timedelta(hours=1)
        assert (
            await collect_inventory(fast, checkpoint, grace=grace)
        ).status == CleanupStatus.SEALED
        sealed, _ = await read_checkpoint(fast, checkpoint)
        assert sealed.cleanup and sealed.cleanup.delete_after

        with patch(
            "tests.factories.inventory_cleanup.server_time",
            return_value=sealed.cleanup.delete_after + timedelta(seconds=1),
        ):
            result = await collect_inventory(fast, checkpoint, grace=grace)

        assert result.status == CleanupStatus.COMPLETED
        assert result.deleted == (4 if changed else 0)
        final, _ = await read_checkpoint(fast, checkpoint)
        assert final == replace(active, cleanup=final.cleanup)
        assert len(await object_keys(fast)) == 2

        restored = await restore_inventory(fast, checkpoint, tmp_path / "restored")
        expected = await export_inventory(engine, next_cut, tmp_path / "expected")
        assert restored == replace(expected, directory=restored.directory)


async def test_assignment_lost_ack_does_not_rotate_twice(
    inventory_refresher: InventoryRefresher,
) -> None:
    client = inventory_refresher.client
    checkpoint = inventory_refresher.checkpoint
    attempts = 0

    async def interrupt(request: Request) -> None:
        nonlocal attempts
        if request.method == "PUT":
            attempts += 1
            if attempts < 4:
                raise ConnectError("No connection")

    async def disconnect(response: Response) -> None:
        if response.request.method == "PUT":
            response.raise_for_status()
            raise ReadTimeout("Lost final response")

    client.event_hooks["request"].append(interrupt)
    client.event_hooks["response"].append(disconnect)

    claimed = await assign_writer(client, checkpoint, previous=None)
    assert attempts == 4
    assert (await read_checkpoint(client, checkpoint))[0] == claimed


@pytest.mark.parametrize("committed", [True, False])
async def test_cancelled_commit_is_resolved_before_consuming_next_request(
    inventory_refresher: InventoryRefresher, committed: bool
) -> None:
    engine = inventory_refresher.engine
    client = inventory_refresher.client
    checkpoint = inventory_refresher.checkpoint
    writer = await InventoryWriter.start(
        engine=engine, client=client, checkpoint=checkpoint
    )
    target = await timestamp(engine)
    writer.request(target)

    async def stop_before(request: Request) -> None:
        if request.method == "PUT":
            client.event_hooks["request"].remove(stop_before)
            raise asyncio.CancelledError

    async def stop_after(response: Response) -> None:
        if response.request.method == "PUT":
            response.raise_for_status()
            client.event_hooks["response"].remove(stop_after)
            raise asyncio.CancelledError

    if committed:
        client.event_hooks["response"].append(stop_after)
    else:
        client.event_hooks["request"].append(stop_before)

    with pytest.raises(asyncio.CancelledError):
        await writer.run_once()

    later = await timestamp(engine)
    writer.request(later)
    if committed:
        assert await writer.run_once() == WriterStatus.RECOVERED
        assert await writer.run_once() == WriterStatus.UPDATED
    else:
        assert await writer.run_once() == WriterStatus.VERIFIED

    current, _ = await read_checkpoint(client, checkpoint)
    assert current.cut == later
    assert current.last_full_cut == (target if committed else later)
    assert await writer.run_once() == WriterStatus.IDLE
