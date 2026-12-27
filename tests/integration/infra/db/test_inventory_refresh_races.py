from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from httpx2 import AsyncClient, ConnectError, ReadTimeout, Request, Response

from tests.factories.block_history import timestamp
from tests.factories.changefeed import object_keys
from tests.factories.inventory_checkpoint import (
    InvalidCheckpoint,
    inventory_directory,
    read_checkpoint,
)
from tests.factories.inventory_cleanup import (
    CleanupResult,
    CleanupStatus,
    collect_inventory,
)
from tests.factories.inventory_refresh import InventoryRefresher, RefreshStatus
from tests.factories.paged_inventory import export_inventory
from tests.factories.s3_inventory import publish, restore_inventory, storage

GRACE = timedelta(hours=1)


async def sweep(client: AsyncClient, checkpoint: str) -> CleanupResult:
    pointer, _ = await read_checkpoint(client, checkpoint)
    assert pointer.cleanup and pointer.cleanup.delete_after

    with patch(
        "tests.factories.inventory_cleanup.server_time",
        return_value=pointer.cleanup.delete_after + timedelta(seconds=1),
    ):
        return await collect_inventory(client, checkpoint, grace=GRACE, page_size=1)


async def test_refresh_preserves_protection_across_interrupted_cleanup(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    tmp_path: Path,
) -> None:
    worker = inventory_refresher
    client = worker.client
    endpoint, checkpoint = inventory_archive
    source = await restore_inventory(client, checkpoint, tmp_path / "source")
    await publish(
        client, replace(source, cut=await timestamp(worker.engine)), checkpoint
    )
    assert (
        await worker.refresh(await timestamp(worker.engine)) == RefreshStatus.ADVANCED
    )
    active, _ = await read_checkpoint(client, checkpoint)
    statuses = []

    async def lose_ack(response: Response) -> None:
        if response.request.method in ("PUT", "DELETE"):
            response.raise_for_status()
            raise ReadTimeout("Lost cleanup response")

    async def record(response: Response) -> None:
        if response.request.method == "PUT":
            statuses.append(response.status_code)

    async with storage(endpoint) as cleanup:

        async def seal(request: Request) -> None:
            if request.method == "PUT":
                client.event_hooks["request"].remove(seal)
                cleanup.event_hooks["response"].append(lose_ack)
                with pytest.raises(ReadTimeout):
                    await collect_inventory(cleanup, checkpoint, grace=GRACE)
                cleanup.event_hooks["response"].remove(lose_ack)

        client.event_hooks["request"].append(seal)
        client.event_hooks["response"].append(record)
        cut = await timestamp(worker.engine)
        assert await worker.refresh(cut) == RefreshStatus.ADVANCED
        assert statuses == [412, 200]

        interrupted, _ = await read_checkpoint(cleanup, checkpoint)
        assert interrupted == replace(active, cut=cut, cleanup=interrupted.cleanup)
        assert interrupted.cleanup and interrupted.cleanup.delete_after is None
        assert interrupted.cleanup.protected == active.generation

        result = await collect_inventory(cleanup, checkpoint, grace=GRACE)
        assert result.status == CleanupStatus.SEALED
        timed, _ = await read_checkpoint(cleanup, checkpoint)
        assert timed.cleanup and timed.cleanup.delete_after

        cleanup.event_hooks["response"].append(lose_ack)
        with pytest.raises(ReadTimeout):
            await sweep(cleanup, checkpoint)
        cleanup.event_hooks["response"].remove(lose_ack)
        assert len(await object_keys(cleanup)) == 3

        next_cut = await timestamp(worker.engine)
        assert await worker.refresh(next_cut) == RefreshStatus.ADVANCED
        updated, _ = await read_checkpoint(cleanup, checkpoint)
        assert updated == replace(timed, cut=next_cut)

        assert await sweep(cleanup, checkpoint) == CleanupResult(
            status=CleanupStatus.COMPLETED, deleted=1
        )
        assert (await sweep(cleanup, checkpoint)).deleted == 0
        assert (await sweep(cleanup, checkpoint)).deleted == 0
        assert set(await object_keys(cleanup)) == {
            f"{inventory_directory(active)}/heads",
            f"{inventory_directory(active)}/blocks",
        }

        final, _ = await read_checkpoint(cleanup, checkpoint)
        assert final.cleanup and final.cleanup.open_epoch == 4
        assert final.cleanup.protected == active.generation
        assert final.upload_epoch == active.upload_epoch

        restored = await restore_inventory(cleanup, checkpoint, tmp_path / "result")
        assert restored == replace(source, cut=next_cut, directory=restored.directory)


@pytest.mark.parametrize("resize", [False, True])
async def test_late_refresh_cannot_relink_a_deleted_generation(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    tmp_path: Path,
    resize: bool,
) -> None:
    slow = inventory_refresher
    engine = slow.engine
    endpoint, checkpoint = inventory_archive
    assert await slow.refresh(await timestamp(engine)) == RefreshStatus.ADVANCED
    initial, _ = await read_checkpoint(slow.client, checkpoint)
    first, second, target = [await timestamp(engine) for _ in range(3)]

    async with storage(endpoint) as writer:
        fast = InventoryRefresher(engine=engine, client=writer, checkpoint=checkpoint)

        async def replace_generation(request: Request) -> None:
            if request.method != "PUT":
                return

            slow.client.event_hooks["request"].remove(replace_generation)
            if resize:
                assert (
                    await fast.refresh(first, block_size=64) == RefreshStatus.PUBLISHED
                )
                assert (
                    await fast.refresh(second, block_size=32) == RefreshStatus.PUBLISHED
                )
            else:
                duplicate = await export_inventory(engine, second, tmp_path / "copy")
                await publish(writer, duplicate, checkpoint)

            await collect_inventory(writer, checkpoint, grace=GRACE)
            assert (await sweep(writer, checkpoint)).deleted == (4 if resize else 2)

        slow.client.event_hooks["request"].append(replace_generation)
        with pytest.raises(InvalidCheckpoint, match="generation changed"):
            await slow.refresh(target)

        current, _ = await read_checkpoint(writer, checkpoint)
        assert current.cut == second
        assert current.generation != initial.generation
        assert current.layout_revision == (2 if resize else 0)
        assert (current.heads, current.blocks) == (initial.heads, initial.blocks)
        assert len(await object_keys(writer)) == 2

        assert await slow.refresh(target) == RefreshStatus.ADVANCED
        restored = await restore_inventory(writer, checkpoint, tmp_path / "active")
        assert restored.cut == target
        assert (await read_checkpoint(writer, checkpoint))[0] == replace(
            current, cut=target
        )


@pytest.mark.parametrize("winner", ["earlier", "same", "later"])
async def test_competing_empty_refreshes_never_move_the_cut_backwards(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    winner: str,
) -> None:
    slow = inventory_refresher
    engine = slow.engine
    endpoint, checkpoint = inventory_archive
    initial, _ = await read_checkpoint(slow.client, checkpoint)
    earlier, target, later = [await timestamp(engine) for _ in range(3)]
    cut = {"earlier": earlier, "same": target, "later": later}[winner]

    async with storage(endpoint) as writer:
        fast = InventoryRefresher(engine=engine, client=writer, checkpoint=checkpoint)

        async def overtake(request: Request) -> None:
            if request.method == "PUT":
                slow.client.event_hooks["request"].remove(overtake)
                assert await fast.refresh(cut) == RefreshStatus.ADVANCED

        slow.client.event_hooks["request"].append(overtake)
        if winner == "later":
            with pytest.raises(InvalidCheckpoint, match="Unexpected inventory cut"):
                await slow.refresh(target)
        else:
            assert await slow.refresh(target) == RefreshStatus.ADVANCED

        current, _ = await read_checkpoint(writer, checkpoint)
        assert current == replace(initial, cut=max(cut, target))
        assert len(await object_keys(writer)) == 2


@pytest.mark.parametrize("last_committed", [True, False])
async def test_lost_final_ack_is_resolved_without_unbounded_retries(
    inventory_refresher: InventoryRefresher, last_committed: bool
) -> None:
    worker = inventory_refresher
    client = worker.client
    pointer, _ = await read_checkpoint(client, worker.checkpoint)
    cut = await timestamp(worker.engine)
    attempts = 0

    async def interrupt(request: Request) -> None:
        nonlocal attempts
        if request.method == "PUT":
            attempts += 1
            if attempts < 4 or not last_committed:
                raise ReadTimeout("Interrupted write")

    async def lose_ack(response: Response) -> None:
        if response.request.method == "PUT":
            response.raise_for_status()
            raise ReadTimeout("Lost final response")

    client.event_hooks["request"].append(interrupt)
    client.event_hooks["response"].append(lose_ack)
    if last_committed:
        assert await worker.refresh(cut) == RefreshStatus.ADVANCED
    else:
        with pytest.raises(InvalidCheckpoint, match="retries exhausted") as failure:
            await worker.refresh(cut)
        assert isinstance(failure.value.__cause__, ReadTimeout)

    assert attempts == 4
    latest, _ = await read_checkpoint(client, worker.checkpoint)
    assert latest == (replace(pointer, cut=cut) if last_committed else pointer)
    assert len(await object_keys(client)) == 2


@pytest.mark.parametrize("committed", [True, False])
async def test_restart_resolves_an_unknown_write_when_control_read_failed(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    tmp_path: Path,
    committed: bool,
) -> None:
    worker = inventory_refresher
    endpoint, checkpoint = inventory_archive
    original, _ = await read_checkpoint(worker.client, checkpoint)
    cut = await timestamp(worker.engine)
    attempts = 0

    async def disconnect(request: Request) -> None:
        nonlocal attempts
        if request.method == "PUT":
            attempts += 1
            if not committed:
                raise ReadTimeout("Write interrupted")
        elif attempts:
            raise ConnectError("Control read interrupted")

    async def drop_response(response: Response) -> None:
        if response.request.method == "PUT":
            response.raise_for_status()
            raise ReadTimeout("Response interrupted")

    worker.client.event_hooks["request"].append(disconnect)
    worker.client.event_hooks["response"].append(drop_response)
    with pytest.raises(ConnectError, match="Control read interrupted"):
        await worker.refresh(cut)
    assert attempts == 1

    async with storage(endpoint) as fresh:
        restarted = InventoryRefresher(
            engine=worker.engine, client=fresh, checkpoint=checkpoint
        )
        expected = RefreshStatus.CURRENT if committed else RefreshStatus.ADVANCED
        assert await restarted.refresh(cut) == expected

        current, _ = await read_checkpoint(fresh, checkpoint)
        assert current == replace(original, cut=cut)
        assert len(await object_keys(fresh)) == 2
        result = await restore_inventory(fresh, checkpoint, tmp_path / "recovered")
        assert result.cut == cut
