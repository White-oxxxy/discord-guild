import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from typing import BinaryIO
from unittest.mock import Mock, patch
from uuid import UUID

import pytest
from httpx2 import ConnectError, ReadTimeout, Request, Response
from msgspec import json

from tests.factories.archive_cut.manifest import InvalidArchiveCut
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.block_history import append, timestamp
from tests.factories.inventory_checkpoint import (
    Checkpoint,
    InvalidCheckpoint,
    InventoryOwnershipLost,
    read_checkpoint,
)
from tests.factories.inventory_cleanup import collect_inventory
from tests.factories.inventory_failover.election import InventoryElection
from tests.factories.inventory_failover.timing import FailoverSettings
from tests.factories.inventory_ownership import assign_writer, renew_writer
from tests.factories.inventory_writer import WriterStatus
from tests.factories.paged_inventory import write_batch
from tests.factories.s3_inventory import storage
from tests.fixtures.changefeed import ChangefeedFiles

SETTINGS = FailoverSettings(jitter=0)


async def approve(cuts: ChangefeedCuts, files: ChangefeedFiles) -> Decimal:
    target = await timestamp(cuts.engine)
    await cuts.confirm(cut=target, marker=files.marker, files=files.files)
    return target


async def observe_silence(
    candidate: InventoryElection, clock: Mock, start: float = 0
) -> None:
    for elapsed in (0, 10, 20):
        clock.return_value = start + elapsed
        assert await candidate.poll() is None

    clock.return_value = start + 30


async def test_manual_mode_cannot_be_taken_over_or_silently_restored(
    changefeed_cuts: ChangefeedCuts,
) -> None:
    cuts = changefeed_cuts
    manual = await assign_writer(cuts.archive, cuts.checkpoint, previous=None)
    candidate = InventoryElection(cuts=cuts)

    with pytest.raises(InvalidCheckpoint, match="Coordinated"):
        await candidate.poll()

    owner = await candidate.activate(previous=manual.writer_id)
    current, _ = await read_checkpoint(cuts.archive, cuts.checkpoint)
    assert current.format_version == 4
    assert current.writer_id == owner.writer_id
    assert current.heartbeat_id is not None

    with pytest.raises(InvalidCheckpoint, match="cannot be disabled"):
        await assign_writer(cuts.archive, cuts.checkpoint, previous=owner.writer_id)

    assert await owner.run_once() == WriterStatus.WAITING_FOR_CUT
    assert (await read_checkpoint(cuts.archive, cuts.checkpoint))[0] == current


async def test_two_standbys_have_one_winner_and_one_full_pass(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
    inventory_archive: tuple[str, str],
) -> None:
    cuts = changefeed_cuts
    clock = Mock(return_value=0)
    owner = await InventoryElection(cuts=cuts, clock=clock).activate(previous=None)
    target = await approve(cuts, changefeed_files)
    endpoint, checkpoint = inventory_archive
    barrier = asyncio.Barrier(2)
    responses = []

    async def synchronize(request: Request) -> None:
        if request.method == "PUT" and str(request.url) == checkpoint:
            await barrier.wait()

    async def record(response: Response) -> None:
        if response.request.method == "PUT":
            responses.append(response.status_code)

    async with storage(endpoint) as left, storage(endpoint) as right:
        candidates = [
            InventoryElection(
                cuts=replace(cuts, archive=client), settings=SETTINGS, clock=clock
            )
            for client in (left, right)
        ]
        for instant in (0, 10, 20):
            clock.return_value = instant
            for candidate in candidates:
                assert await candidate.poll() is None

        for client in (left, right):
            client.event_hooks["request"].append(synchronize)
            client.event_hooks["response"].append(record)

        clock.return_value = 30
        async with asyncio.timeout(5):
            results = await asyncio.gather(
                *(candidate.poll() for candidate in candidates)
            )

        for client in (left, right):
            client.event_hooks["request"].remove(synchronize)
            client.event_hooks["response"].remove(record)

        assert sorted(responses) == [200, 412]
        (winner,) = (writer for writer in results if writer is not None)
        assert winner.writer_id != owner.writer_id

        with pytest.raises(InventoryOwnershipLost):
            await owner.run_once()

        assert await winner.run_once() == WriterStatus.VERIFIED
        assert await winner.run_once() == WriterStatus.IDLE

        current, _ = await read_checkpoint(left, checkpoint)
        assert current.writer_id == winner.writer_id
        assert current.cut == current.last_full_cut == target


@pytest.mark.parametrize("event", ["heartbeat", "publication", "cleanup"])
async def test_takeover_rechecks_progress_after_conflict(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
    inventory_archive: tuple[str, str],
    event: str,
) -> None:
    cuts = changefeed_cuts
    clock = Mock(return_value=0)
    owner = await InventoryElection(cuts=cuts, clock=clock).activate(previous=None)
    initial, _ = await read_checkpoint(cuts.archive, cuts.checkpoint)
    target = await approve(cuts, changefeed_files)
    endpoint, checkpoint = inventory_archive

    async with storage(endpoint) as client:
        candidate = InventoryElection(
            cuts=replace(cuts, archive=client), clock=clock, settings=SETTINGS
        )
        await observe_silence(candidate, clock)
        statuses = []

        async def change_before_put(request: Request) -> None:
            if request.method != "PUT":
                return

            client.event_hooks["request"].remove(change_before_put)
            if event == "heartbeat":
                await renew_writer(cuts.archive, checkpoint, owner.writer_id)
            elif event == "publication":
                assert await owner.run_once() == WriterStatus.VERIFIED
            else:
                await collect_inventory(
                    cuts.archive, checkpoint, grace=timedelta(hours=1)
                )

        async def record(response: Response) -> None:
            if response.request.method == "PUT":
                statuses.append(response.status_code)

        client.event_hooks["request"].append(change_before_put)
        client.event_hooks["response"].append(record)
        successor = await candidate.poll()
        current, _ = await read_checkpoint(client, checkpoint)

        if event == "cleanup":
            assert statuses == [412, 200]
            assert successor is not None
            assert current.writer_id == successor.writer_id
            assert current.cleanup is not None
            assert current.cleanup.protected == initial.generation
        else:
            assert statuses == [412]
            assert successor is None
            assert current.writer_id == owner.writer_id
            assert current.heartbeat_id != initial.heartbeat_id
            if event == "publication":
                assert current.cut == current.last_full_cut == target
            else:
                assert current == replace(initial, heartbeat_id=current.heartbeat_id)


async def test_full_scan_renews_only_after_progress_and_publishes_new_heartbeat(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
) -> None:
    cuts = changefeed_cuts
    clock = Mock(return_value=0)
    owner = await InventoryElection(cuts=cuts, clock=clock).activate(previous=None)
    initial, _ = await read_checkpoint(cuts.archive, cuts.checkpoint)
    writes: list[Checkpoint] = []

    async def record(request: Request) -> None:
        if request.method == "PUT" and str(request.url) == cuts.checkpoint:
            writes.append(json.decode(request.content, type=Checkpoint))

    cuts.archive.event_hooks["request"].append(record)
    clock.return_value = 100
    assert await owner.run_once() == WriterStatus.WAITING_FOR_CUT
    assert not writes

    async with cuts.engine.begin() as connection:
        await append(connection, UUID(int=1), 36, 36, (("history", "1"),))

    target = await approve(cuts, changefeed_files)

    async def advance_time(output: BinaryIO, data: bytes) -> None:
        await write_batch(output, data)
        clock.return_value = 111

    with patch("tests.factories.paged_inventory.write_batch", new=advance_time):
        assert await owner.run_once() == WriterStatus.VERIFIED

    first, second, published = writes
    assert first == replace(initial, heartbeat_id=first.heartbeat_id)
    assert second == replace(initial, heartbeat_id=second.heartbeat_id)
    assert len({row.heartbeat_id for row in (initial, *writes)}) == 4
    assert published.format_version == 4
    assert published.writer_id == owner.writer_id
    assert published.generation != initial.generation
    assert published.cut == published.last_full_cut == target

    newer = await approve(cuts, changefeed_files)
    assert await owner.run_once() == WriterStatus.UPDATED
    assert len(writes) == 4
    assert writes[-1].heartbeat_id != published.heartbeat_id
    assert writes[-1].cut == newer
    assert writes[-1].last_full_cut == target


@pytest.mark.parametrize("confirmable", [True, False])
async def test_uncertain_takeover_requires_confirmation_before_publishing(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
    confirmable: bool,
) -> None:
    cuts = changefeed_cuts
    clock = Mock(return_value=0)
    owner = await InventoryElection(cuts=cuts, clock=clock).activate(previous=None)
    target = await approve(cuts, changefeed_files)
    candidate = InventoryElection(cuts=cuts, settings=SETTINGS, clock=clock)
    await observe_silence(candidate, clock)
    writes = []

    async def unavailable(request: Request) -> None:
        if str(request.url) == cuts.checkpoint:
            cuts.archive.event_hooks["request"].remove(unavailable)
            raise ConnectError("Confirmation unavailable", request=request)

    async def lose_response(response: Response) -> None:
        request = response.request
        if request.method == "PUT" and str(request.url) == cuts.checkpoint:
            writes.append(response.status_code)
            cuts.archive.event_hooks["response"].remove(lose_response)
            if not confirmable:
                cuts.archive.event_hooks["request"].append(unavailable)
            raise ReadTimeout("Lost response", request=request)

    cuts.archive.event_hooks["response"].append(lose_response)
    if confirmable:
        successor = await candidate.poll()
    else:
        with pytest.raises(ConnectError, match="unavailable"):
            await candidate.poll()

        unknown, _ = await read_checkpoint(cuts.archive, cuts.checkpoint)
        assert unknown.writer_id != owner.writer_id
        assert unknown.cut < target
        assert unknown.last_full_cut is None
        await observe_silence(candidate, clock, 31)
        successor = await candidate.poll()

    assert writes == [200]
    assert successor is not None
    assert await successor.run_once() == WriterStatus.VERIFIED
    current, _ = await read_checkpoint(cuts.archive, cuts.checkpoint)
    assert current.writer_id == successor.writer_id
    assert current.cut == current.last_full_cut == target


async def test_failed_poll_and_restart_discard_silence(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
) -> None:
    cuts = changefeed_cuts
    clock = Mock(return_value=0)
    owner = await InventoryElection(cuts=cuts, clock=clock).activate(previous=None)
    candidate = InventoryElection(cuts=cuts, settings=SETTINGS, clock=clock)
    await observe_silence(candidate, clock)
    assert await candidate.poll() is None

    await approve(cuts, changefeed_files)
    await observe_silence(candidate, clock, 31)

    async def disconnect(request: Request) -> None:
        if str(request.url) == cuts.url:
            cuts.archive.event_hooks["request"].remove(disconnect)
            raise ConnectError("Lost connection", request=request)

    cuts.archive.event_hooks["request"].append(disconnect)
    with pytest.raises(ConnectError):
        await candidate.poll()

    await observe_silence(candidate, clock, 62)
    candidate = InventoryElection(cuts=cuts, settings=SETTINGS, clock=clock)
    await observe_silence(candidate, clock, 93)
    assert (await read_checkpoint(cuts.archive, cuts.checkpoint))[
        0
    ].writer_id == owner.writer_id
    assert await candidate.poll() is not None


async def test_missing_file_prevents_automatic_takeover(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
) -> None:
    cuts = changefeed_cuts
    clock = Mock(return_value=0)
    owner = await InventoryElection(cuts=cuts, clock=clock).activate(previous=None)
    await approve(cuts, changefeed_files)
    candidate = InventoryElection(cuts=cuts, settings=SETTINGS, clock=clock)
    await observe_silence(candidate, clock)

    key = next(iter(changefeed_files.files))
    (await cuts.feed.delete(key)).raise_for_status()
    with pytest.raises(InvalidArchiveCut, match="Missing"):
        await candidate.poll()

    current, _ = await read_checkpoint(cuts.archive, cuts.checkpoint)
    assert current.writer_id == owner.writer_id
    assert current.last_full_cut is None


async def test_resuming_a_stalled_publication_cannot_replace_the_successor(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
    inventory_archive: tuple[str, str],
) -> None:
    cuts = changefeed_cuts
    clock = Mock(return_value=0)
    owner = await InventoryElection(cuts=cuts, clock=clock).activate(previous=None)
    async with cuts.engine.begin() as connection:
        await append(connection, UUID(int=1), 36, 36, (("history", "1"),))

    target = await approve(cuts, changefeed_files)
    endpoint, checkpoint = inventory_archive
    paused = asyncio.Event()
    release = asyncio.Event()

    async def pause_before_commit(request: Request) -> None:
        if request.method == "PUT" and str(request.url) == checkpoint:
            paused.set()
            await release.wait()

    async def publish_old_result() -> None:
        with pytest.raises(InventoryOwnershipLost):
            await owner.run_once()

    cuts.archive.event_hooks["request"].append(pause_before_commit)
    async with storage(endpoint) as client:
        candidate = InventoryElection(
            cuts=replace(cuts, archive=client), clock=clock, settings=SETTINGS
        )
        async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
            tasks.create_task(publish_old_result())
            await paused.wait()
            await observe_silence(candidate, clock)
            successor = await candidate.poll()
            assert successor is not None
            assert await successor.run_once() == WriterStatus.VERIFIED
            release.set()

        with pytest.raises(InventoryOwnershipLost, match="retired"):
            await owner.run_once()

        current, _ = await read_checkpoint(client, checkpoint)
        assert current.writer_id == successor.writer_id
        assert current.cut == current.last_full_cut == target


@pytest.mark.parametrize(("per_file", "expected"), [(15, True), (21, False)])
async def test_long_archive_check_keeps_observing_the_owner(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
    per_file: int,
    expected: bool,
) -> None:
    cuts = changefeed_cuts
    clock = Mock(return_value=0)
    await InventoryElection(cuts=cuts, clock=clock).activate(previous=None)
    await approve(cuts, changefeed_files)
    candidate = InventoryElection(cuts=cuts, clock=clock, settings=SETTINGS)
    await observe_silence(candidate, clock)

    async def delay_file(request: Request) -> None:
        if request.url.path.endswith(".ndjson"):
            clock.return_value += per_file

    cuts.feed.event_hooks["request"].append(delay_file)
    assert (await candidate.poll() is not None) is expected
