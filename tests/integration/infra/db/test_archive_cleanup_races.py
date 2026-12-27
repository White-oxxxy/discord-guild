import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from httpx2 import ReadTimeout, Request

from tests.factories.archive_cut.manifest import InvalidArchiveCut
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.inventory_cleanup import CleanupStatus
from tests.factories.s3_inventory import storage
from tests.fixtures.changefeed import collect_archive, seed_changefeed

START = datetime(2026, 12, 27, tzinfo=UTC)
GRACE = timedelta(hours=1)


@pytest.mark.parametrize("expired", [False, True])
async def test_paused_reader_never_combines_two_cuts(
    changefeed_cuts: ChangefeedCuts, expired: bool
) -> None:
    cuts = changefeed_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    legacy = await cuts.audit()
    paused = asyncio.Event()
    release = asyncio.Event()

    async def pause_page(request: Request) -> None:
        if "/page/" in request.url.path:
            paused.set()
            await release.wait()

    async with (
        asyncio.timeout(30),
        storage(str(cuts.archive.base_url).rstrip("/")) as client,
        asyncio.TaskGroup() as tasks,
    ):
        reader = replace(cuts, archive=client, feed=client)
        client.event_hooks["request"].append(pause_page)

        async def read() -> int:
            if expired:
                with pytest.raises(InvalidArchiveCut, match="Missing changefeed page"):
                    _ = [entry async for entry in reader.entries(legacy)]

                return 0

            return len([entry async for entry in reader.entries(legacy)])

        job = tasks.create_task(read())
        await paused.wait()
        await collect_archive(cuts, START)
        await seed_changefeed(cuts, 1, 2)
        await cuts.confirm(cut=Decimal(3), marker=marker)

        now = START + (2 if expired else 1) * GRACE
        result = await collect_archive(cuts, now)
        assert result.deleted == (2 if expired else 0)

        release.set()
        assert await job == (0 if expired else 1)
        latest = await reader.audit()
        assert latest.cut == 3
        assert len([item async for item in reader.entries(latest)]) == 2


@pytest.mark.parametrize("pause_at", ["legacy", "index", "ready"])
async def test_paused_writer_rebuilds_after_its_staged_objects_are_deleted(
    changefeed_cuts: ChangefeedCuts, pause_at: str
) -> None:
    cuts = changefeed_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    if pause_at != "legacy":
        await collect_archive(cuts, START)

    await seed_changefeed(cuts, 1, 2)
    paused = asyncio.Event()
    release = asyncio.Event()
    attempts = []

    async def pause_upload(request: Request) -> None:
        if request.method != "PUT":
            return

        root = str(request.url) == cuts.url
        if root:
            attempts.append(request.url)

        stage = "/index/" in request.url.path if pause_at == "index" else root
        if stage and not paused.is_set():
            paused.set()
            await release.wait()

    async with (
        asyncio.timeout(30),
        storage(str(cuts.archive.base_url).rstrip("/")) as client,
        asyncio.TaskGroup() as tasks,
    ):
        writer = replace(cuts, archive=client, feed=client)
        client.event_hooks["request"].append(pause_upload)
        job = tasks.create_task(writer.confirm(cut=Decimal(3), marker=marker))
        await paused.wait()

        if pause_at == "legacy":
            await collect_archive(cuts, START)

        first = await collect_archive(cuts, START + 2 * GRACE)
        second = await collect_archive(cuts, START + 4 * GRACE)
        assert first.deleted == (4 if pause_at == "legacy" else 2)
        assert second.deleted == {"legacy": 0, "index": 1, "ready": 2}[pause_at]
        assert (await cuts.audit()).cut == 2

        release.set()
        await job
        assert len(attempts) == 2

    ready = await cuts.audit()
    assert ready.cleanup and ready.index
    assert ready.cut == 3
    assert ready.index.epoch == ready.cleanup.open_epoch == 4
    assert ready.index.file_count == 2

    retry = await collect_archive(cuts, START + 6 * GRACE)
    assert retry.deleted == (1 if pause_at == "index" else 0)
    assert (await cuts.audit()).index == ready.index


async def test_stale_delete_cannot_remove_the_same_content_in_a_new_epoch(
    changefeed_cuts: ChangefeedCuts,
) -> None:
    cuts = changefeed_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await collect_archive(cuts, START)
    await seed_changefeed(cuts, 1, 2)
    staged = []
    published = []

    async def stop_publication(request: Request) -> None:
        if request.method != "PUT":
            return

        if str(request.url) == cuts.url:
            raise ReadTimeout("Stopped before publication", request=request)

        staged.append(request.url.path)

    cuts.archive.event_hooks["request"].append(stop_publication)
    with pytest.raises(InvalidArchiveCut, match="Unconfirmed"):
        await cuts.confirm(cut=Decimal(3), marker=marker)
    cuts.archive.event_hooks["request"].remove(stop_publication)
    assert len(staged) == 2

    await collect_archive(cuts, START + 2 * GRACE)
    paused = asyncio.Event()
    release = asyncio.Event()

    async def delay_delete(request: Request) -> None:
        if request.method == "DELETE" and "/page/" in request.url.path:
            assert request.url.path == staged[0]
            paused.set()
            await release.wait()

    async def record_publication(request: Request) -> None:
        if request.method == "PUT" and "/page/" in request.url.path:
            published.append(request.url.path)

    async with (
        asyncio.timeout(30),
        storage(str(cuts.archive.base_url).rstrip("/")) as client,
        asyncio.TaskGroup() as tasks,
    ):
        delayed = replace(cuts, archive=client, feed=client)
        client.event_hooks["request"].append(delay_delete)
        now = START + 4 * GRACE
        job = tasks.create_task(collect_archive(delayed, now))
        await paused.wait()
        assert (await collect_archive(cuts, now)).deleted == 1

        cuts.archive.event_hooks["request"].append(record_publication)
        await cuts.confirm(cut=Decimal(3), marker=marker)
        assert len(published) == 1
        assert published[0] != staged[0]
        assert published[0].split("/")[-1] == staged[0].split("/")[-1]

        release.set()
        assert (await job).status == CleanupStatus.CONFLICT

    ready = await cuts.audit()
    assert ready.index and ready.index.file_count == 2
    assert ready.cut == 3


@pytest.mark.parametrize("phase", ["seal", "deadline", "sweep"])
async def test_writer_can_advance_during_cleanup_without_losing_its_index(
    versioned_cuts: ChangefeedCuts, phase: str
) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    if phase == "sweep":
        await collect_archive(cuts, START)

    await seed_changefeed(cuts, 1, 2)
    root_writes = 0
    published = False

    async def publish_during_cleanup(request: Request) -> None:
        nonlocal root_writes, published
        if published:
            return

        if request.method == "PUT" and str(request.url) == cuts.url:
            root_writes += 1
            if phase == "sweep" or root_writes != (2 if phase == "deadline" else 1):
                return

        elif request.method != "DELETE" or phase != "sweep":
            return

        await cuts.confirm(cut=Decimal(3), marker=marker)
        published = True

    now = START + 2 * GRACE
    async with storage(str(cuts.archive.base_url).rstrip("/")) as remote:
        collector = replace(cuts, archive=remote, feed=remote)
        remote.event_hooks["request"].append(publish_during_cleanup)
        result = await collect_archive(collector, now)

    assert published
    active = await cuts.audit()
    assert active.cut == 3 and active.index and active.index.file_count == 2

    if phase == "sweep":
        assert result.status == CleanupStatus.COMPLETED
        assert result.deleted == 2
    else:
        assert result.status == CleanupStatus.CONFLICT
        assert not result.deleted
        if phase == "deadline":
            assert active.cleanup is not None and active.cleanup.delete_after is None
        else:
            assert active.cleanup is None

        restarted = await collect_archive(cuts, now)
        assert restarted.status == CleanupStatus.SEALED

    finished = await collect_archive(cuts, now + 2 * GRACE)
    assert finished.status == CleanupStatus.COMPLETED
    restored = await cuts.audit()
    assert restored.cut == 3 and restored.index and restored.index.file_count == 2
