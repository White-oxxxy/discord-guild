from dataclasses import replace
from datetime import timedelta
from uuid import UUID

import pytest
from httpx2 import ReadTimeout, Request, Response

from tests.factories.block_history import append, timestamp
from tests.factories.changefeed import object_keys
from tests.factories.inventory_checkpoint import InvalidCheckpoint, read_checkpoint
from tests.factories.inventory_cleanup import CleanupStatus, collect_inventory
from tests.factories.inventory_refresh import InventoryRefresher, RefreshStatus
from tests.factories.s3_inventory import storage


@pytest.mark.parametrize(
    ("slow_full", "fast_full", "winner", "expected_writes"),
    [
        (True, False, "earlier", [412, 200]),
        (True, False, "same", [412, 200]),
        (True, False, "later", [412, 200]),
        (False, True, "earlier", [412, 200]),
        (True, True, "later", [412]),
    ],
)
async def test_same_files_keep_both_highest_cuts_when_writers_race(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    slow_full: bool,
    fast_full: bool,
    winner: str,
    expected_writes: list[int],
) -> None:
    slow = inventory_refresher
    engine = slow.engine
    endpoint, checkpoint = inventory_archive
    initial, _ = await read_checkpoint(slow.client, checkpoint)
    earlier, target, later = [await timestamp(engine) for _ in range(3)]
    cut = {"earlier": earlier, "same": target, "later": later}[winner]
    statuses = []

    async def record(response: Response) -> None:
        if response.request.method == "PUT":
            statuses.append(response.status_code)

    async with storage(endpoint) as other:
        fast = InventoryRefresher(engine=engine, client=other, checkpoint=checkpoint)

        async def overtake(request: Request) -> None:
            if request.method == "PUT":
                slow.client.event_hooks["request"].remove(overtake)
                assert (
                    await fast.refresh(cut, rebuild=fast_full) == RefreshStatus.ADVANCED
                )

        slow.client.event_hooks["request"].append(overtake)
        slow.client.event_hooks["response"].append(record)
        assert await slow.refresh(target, rebuild=slow_full) == RefreshStatus.ADVANCED
        assert statuses == expected_writes

        latest, _ = await read_checkpoint(other, checkpoint)
        assert latest == replace(
            initial, cut=max(cut, target), last_full_cut=cut if fast_full else target
        )
        assert len(await object_keys(other)) == 2


@pytest.mark.parametrize("with_changes", [True, False])
async def test_ack_loss_on_final_conditional_write_confirms_full_cut_once(
    inventory_refresher: InventoryRefresher, with_changes: bool
) -> None:
    worker = inventory_refresher
    if with_changes:
        async with worker.engine.begin() as connection:
            await append(connection, UUID(int=1), 36, 36, (("history", "1"),))

    attempts = 0

    async def interrupt(request: Request) -> None:
        nonlocal attempts
        if request.method == "PUT" and str(request.url) == worker.checkpoint:
            attempts += 1
            if attempts < 4:
                raise ReadTimeout("Interrupted write")

    async def lose_ack(response: Response) -> None:
        request = response.request
        if request.method == "PUT" and str(request.url) == worker.checkpoint:
            response.raise_for_status()
            raise ReadTimeout("Lost final response")

    worker.client.event_hooks["request"].append(interrupt)
    worker.client.event_hooks["response"].append(lose_ack)
    full = await timestamp(worker.engine)
    expected = RefreshStatus.PUBLISHED if with_changes else RefreshStatus.ADVANCED
    assert await worker.refresh(full, rebuild=True) == expected
    assert attempts == 4

    latest, _ = await read_checkpoint(worker.client, worker.checkpoint)
    assert latest.last_full_cut == latest.cut == full
    assert len(await object_keys(worker.client)) == (4 if with_changes else 2)


@pytest.mark.parametrize("same_cut", [False, True])
async def test_full_scan_cannot_certify_a_competing_generation(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    same_cut: bool,
) -> None:
    slow = inventory_refresher
    engine = slow.engine
    endpoint, checkpoint = inventory_archive
    verified = await timestamp(engine)
    await slow.refresh(verified, rebuild=True)
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 36, 36, (("history", "1"),))

    earlier = await timestamp(engine)
    target = earlier if same_cut else await timestamp(engine)
    async with storage(endpoint) as other:
        fast = InventoryRefresher(engine=engine, client=other, checkpoint=checkpoint)

        async def race(request: Request) -> None:
            if request.method == "PUT" and str(request.url) == checkpoint:
                slow.client.event_hooks["request"].remove(race)
                assert await fast.refresh(earlier) == RefreshStatus.PUBLISHED

        slow.client.event_hooks["request"].append(race)
        reason = "verification not recorded" if same_cut else "generation changed"
        with pytest.raises(InvalidCheckpoint, match=reason):
            await slow.refresh(target, rebuild=True)

        current, _ = await read_checkpoint(other, checkpoint)
        assert current.cut == earlier
        assert current.last_full_cut == verified

        retry = await timestamp(engine)
        assert await slow.refresh(retry, rebuild=True) == RefreshStatus.ADVANCED
        confirmed, _ = await read_checkpoint(other, checkpoint)
        assert confirmed == replace(current, cut=retry, last_full_cut=retry)


async def test_publication_retry_inherits_concurrent_proof_and_cleanup_window(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
) -> None:
    slow = inventory_refresher
    engine = slow.engine
    endpoint, checkpoint = inventory_archive
    full = await timestamp(engine)
    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 36, 36, (("history", "1"),))

    target = await timestamp(engine)
    async with storage(endpoint) as other:
        fast = InventoryRefresher(engine=engine, client=other, checkpoint=checkpoint)

        async def verify_and_seal(request: Request) -> None:
            if request.method == "PUT" and str(request.url) == checkpoint:
                slow.client.event_hooks["request"].remove(verify_and_seal)
                assert await fast.refresh(full, rebuild=True) == RefreshStatus.ADVANCED
                result = await collect_inventory(
                    other, checkpoint, grace=timedelta(hours=1)
                )
                assert result.status == CleanupStatus.SEALED

        slow.client.event_hooks["request"].append(verify_and_seal)
        assert await slow.refresh(target) == RefreshStatus.PUBLISHED
        latest, _ = await read_checkpoint(other, checkpoint)
        assert latest.upload_epoch == 1
        assert latest.cleanup is not None
        assert latest.cleanup.delete_after is not None
        assert latest.cut == target
        assert latest.last_full_cut == full
