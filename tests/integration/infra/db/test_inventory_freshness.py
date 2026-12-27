from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from httpx2 import AsyncClient, Request, Response
from sqlalchemy import update

from src.infra.db.models.event_store import DomainEventModel, EventSequenceEntryModel
from tests.factories.block_history import append, timestamp
from tests.factories.changefeed import object_keys
from tests.factories.inventory_checkpoint import InvalidCheckpoint, read_checkpoint
from tests.factories.inventory_cleanup import CleanupStatus, collect_inventory
from tests.factories.inventory_cost.metrics import Traffic, transfer
from tests.factories.inventory_freshness import InventoryMonitor, VerificationStatus
from tests.factories.inventory_refresh import InventoryRefresher, RefreshStatus
from tests.factories.paged_inventory import export_inventory
from tests.factories.s3_inventory import (
    full_comparison,
    publish,
    restore_inventory,
    storage,
)


def monitor(worker: InventoryRefresher, client: AsyncClient) -> InventoryMonitor:
    return InventoryMonitor(
        engine=worker.engine,
        client=client,
        checkpoint=worker.checkpoint,
        interval=timedelta(hours=1),
        max_age=timedelta(hours=2),
        timeout=timedelta(seconds=5),
    )


async def test_proof_survives_incremental_publication_cleanup_and_restart(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
) -> None:
    worker = inventory_refresher
    client = worker.client
    engine = worker.engine
    endpoint, checkpoint = inventory_archive
    probe = monitor(worker, client)
    assert (await probe.read()).status == VerificationStatus.UNVERIFIED

    assert await worker.refresh(await timestamp(engine)) == RefreshStatus.ADVANCED
    assert (await probe.read()).status == VerificationStatus.UNVERIFIED
    before, legacy = await read_checkpoint(client, checkpoint)
    assert b"last_full_cut" not in legacy.content

    full = await timestamp(engine)
    assert await worker.refresh(full, rebuild=True) == RefreshStatus.ADVANCED
    verified, response = await read_checkpoint(client, checkpoint)
    assert verified == replace(before, cut=full, last_full_cut=full)
    assert len(response.content) - len(legacy.content) == len(
        f',"last_full_cut":"{full}"'.encode()
    )
    assert (await probe.read()).status == VerificationStatus.FRESH
    assert len(await object_keys(client)) == 2

    async with engine.begin() as connection:
        await append(connection, UUID(int=1), 36, 36, (("history", "1"),))

    assert await worker.refresh(await timestamp(engine)) == RefreshStatus.PUBLISHED
    changed, _ = await read_checkpoint(client, checkpoint)
    assert changed.generation != verified.generation
    assert changed.last_full_cut == full

    result = await collect_inventory(client, checkpoint, grace=timedelta(hours=1))
    assert result.status == CleanupStatus.SEALED
    idle = await timestamp(engine)
    assert await worker.refresh(idle) == RefreshStatus.ADVANCED
    assert await worker.refresh(idle) == RefreshStatus.CURRENT

    async with storage(endpoint) as reader:
        requests = []

        async def record(request: Request) -> None:
            requests.append((request.method, str(request.url)))

        reader.event_hooks["request"].append(record)
        restarted = monitor(worker, reader)
        restored = await restarted.read()
        assert requests == [("GET", checkpoint)]
        assert restored.status == VerificationStatus.FRESH
        assert restored.last_full_cut == full
        assert restored.cut == idle
        assert restored.measured_at is not None
        assert restored.age_ns == int(restored.measured_at) - int(full)

        with patch(
            "tests.factories.inventory_freshness.timestamp",
            return_value=Decimal(int(full) + 3600 * 10**9),
        ):
            assert (await restarted.read()).status == VerificationStatus.DUE

        later = await timestamp(engine)
        assert await worker.refresh(later, block_size=64) == RefreshStatus.PUBLISHED
        resized, _ = await read_checkpoint(reader, checkpoint)
        assert resized.cleanup is not None
        assert resized.last_full_cut == later
        assert resized.layout_revision == 1

        async with engine.begin() as connection:
            await append(connection, UUID(int=1), 37, 37, (("history", "1"),))

        appended = await timestamp(engine)
        assert await worker.refresh(appended, rebuild=True) == RefreshStatus.PUBLISHED
        current, _ = await read_checkpoint(reader, checkpoint)
        assert current.last_full_cut == appended
        assert current.generation != resized.generation
        assert current.cleanup == resized.cleanup


@pytest.mark.parametrize("table", ["events", "positions"])
async def test_closed_block_damage_cannot_be_hidden_by_newer_incremental_cuts(
    inventory_refresher: InventoryRefresher,
    inventory_archive: tuple[str, str],
    table: str,
) -> None:
    worker = inventory_refresher
    engine = worker.engine
    endpoint, checkpoint = inventory_archive
    verified = await timestamp(engine)
    assert await worker.refresh(verified, rebuild=True) == RefreshStatus.ADVANCED

    async with engine.begin() as connection:
        if table == "events":
            await connection.execute(
                update(DomainEventModel)
                .where(DomainEventModel.aggregate_version == 17)
                .values(payload={"corrupt": True})
            )
        else:
            await connection.execute(
                update(EventSequenceEntryModel)
                .where(EventSequenceEntryModel.position == 17)
                .values(id=uuid4())
            )

        await append(connection, UUID(int=1), 36, 36, (("history", "1"),))

    assert await worker.refresh(await timestamp(engine)) == RefreshStatus.PUBLISHED
    pointer, before = await read_checkpoint(worker.client, checkpoint)
    assert pointer.cut > verified
    assert pointer.last_full_cut == verified

    with pytest.raises(AssertionError, match="History changed"):
        await worker.refresh(await timestamp(engine), rebuild=True)

    assert (await worker.client.get(checkpoint)).content == before.content

    idle = await timestamp(engine)
    assert await worker.refresh(idle) == RefreshStatus.ADVANCED
    async with storage(endpoint) as reader:
        probe = monitor(worker, reader)
        with patch(
            "tests.factories.inventory_freshness.timestamp",
            return_value=Decimal(int(verified) + 7200 * 10**9),
        ):
            stale = await probe.read()

        assert stale.status == VerificationStatus.OVERDUE
        assert stale.last_full_cut == verified
        assert stale.age_ns == 7200 * 10**9
        assert stale.cut == idle
        assert len(await object_keys(reader)) == 4


async def test_standalone_export_cannot_replace_a_verified_baseline(
    inventory_refresher: InventoryRefresher,
    tmp_path: Path,
) -> None:
    worker = inventory_refresher
    await worker.refresh(await timestamp(worker.engine), rebuild=True)
    baseline, before = await read_checkpoint(worker.client, worker.checkpoint)
    keys = await object_keys(worker.client)

    async with worker.engine.begin() as connection:
        await connection.execute(
            update(DomainEventModel)
            .where(DomainEventModel.aggregate_version == 17)
            .values(payload={"corrupt": True})
        )

    cut = await timestamp(worker.engine)
    unverified = await export_inventory(worker.engine, cut, tmp_path / "standalone")
    with pytest.raises(InvalidCheckpoint, match="requires comparison"):
        await publish(worker.client, unverified, worker.checkpoint)

    with pytest.raises(
        InvalidCheckpoint, match="Missing matching inventory comparison"
    ):
        await publish(worker.client, unverified, worker.checkpoint, baseline=baseline)

    with pytest.raises(AssertionError, match="History changed"):
        await worker.refresh(cut, rebuild=True)

    assert (await worker.client.get(worker.checkpoint)).content == before.content
    assert await object_keys(worker.client) == keys


async def test_cached_refresh_transfers_only_the_verified_checkpoint(
    inventory_refresher: InventoryRefresher,
) -> None:
    worker = inventory_refresher
    full = await timestamp(worker.engine)
    await worker.refresh(full, rebuild=True)
    verified, previous = await read_checkpoint(worker.client, worker.checkpoint)
    responses: list[Response] = []

    async def record(response: Response) -> None:
        responses.append(response)

    worker.client.event_hooks["response"].append(record)
    idle = await timestamp(worker.engine)
    assert await worker.refresh(idle) == RefreshStatus.ADVANCED
    worker.client.event_hooks["response"].remove(record)

    latest, current = await read_checkpoint(worker.client, worker.checkpoint)
    assert latest == replace(verified, cut=idle)
    traffic = transfer(responses)
    assert traffic == Traffic(
        gets=3,
        puts=1,
        downloaded=len(previous.content),
        uploaded=len(current.content),
        not_modified=2,
    )
    print(f"verified refresh: {traffic}")


async def test_comparison_binds_both_cuts_hashes_and_layout(
    inventory_refresher: InventoryRefresher, tmp_path: Path
) -> None:
    worker = inventory_refresher
    pointer, _ = await read_checkpoint(worker.client, worker.checkpoint)
    previous = await restore_inventory(
        worker.client, worker.checkpoint, tmp_path / "source"
    )
    cut = await timestamp(worker.engine)
    current = await export_inventory(
        worker.engine, cut, tmp_path / "checked", previous=previous, rebuild=True
    )
    assert full_comparison(current, pointer)

    for changed in (
        replace(current, cut=await timestamp(worker.engine)),
        replace(current, heads="f" * 64),
        replace(current, size=64),
        replace(current, comparison=None),
    ):
        with pytest.raises(InvalidCheckpoint, match="matching inventory comparison"):
            full_comparison(changed, pointer)

    for baseline in (
        replace(pointer, cut=cut),
        replace(pointer, blocks="f" * 64),
        replace(pointer, layout_revision=2),
    ):
        with pytest.raises(InvalidCheckpoint, match="matching inventory comparison"):
            full_comparison(current, baseline)

    later = await timestamp(worker.engine)
    incremental = await export_inventory(
        worker.engine, later, tmp_path / "incremental", previous=current
    )
    assert not full_comparison(incremental, replace(pointer, cut=cut))
