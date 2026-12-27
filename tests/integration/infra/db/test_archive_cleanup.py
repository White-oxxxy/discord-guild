import os
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from errno import ENOSPC
from time import perf_counter
from unittest.mock import patch

import pytest
from httpx2 import ReadTimeout, Request, Response

from tests.factories.archive_cut import pages
from tests.factories.archive_cut.layout import (
    index_path,
    page_count,
    page_path,
    page_reference,
)
from tests.factories.archive_cut.manifest import InvalidArchiveCut, ReadyCut
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.inventory_cleanup import CleanupResult, CleanupStatus
from tests.factories.s3_inventory import storage
from tests.fixtures.changefeed import (
    collect_archive,
    enable_versioning,
    seed_changefeed,
)

GRACE = timedelta(hours=1)
START = datetime(2026, 12, 27, tzinfo=UTC)


async def snapshot(cuts: ChangefeedCuts) -> ReadyCut:
    ready = await cuts.latest(Decimal(1))
    assert ready is not None
    return ready


async def parts(cuts: ChangefeedCuts, ready: ReadyCut) -> list[str]:
    index = ready.index
    assert index is not None
    pages = cuts.page_store()
    keys = [index_path(index)]
    async with pages.open_index(index) as source:
        for i in range(page_count(index)):
            keys.append(page_path(page_reference(source, index, i), i))

    return [f"{pages.directory}/{key}" for key in keys]


async def test_sweep_keeps_shared_page_and_distinct_readable_cuts(
    versioned_cuts: ChangefeedCuts,
) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 257)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    legacy = await snapshot(cuts)
    original = await parts(cuts, legacy)

    deleted = []

    async def record(request: Request) -> None:
        if request.method == "DELETE":
            assert request.headers["if-match"]
            deleted.append(str(request.url))

    cuts.archive.event_hooks["request"].append(record)
    assert await collect_archive(cuts, START) == CleanupResult(
        status=CleanupStatus.SEALED
    )
    pinned = await snapshot(cuts)
    assert pinned.format_version == 3
    assert pinned.cut == legacy.cut
    assert pinned.cleanup is not None
    assert pinned.cleanup.delete_after == START + GRACE
    old_index, shared, old_tail = await parts(cuts, pinned)

    await seed_changefeed(cuts, 257, 258)
    await cuts.confirm(cut=Decimal(3), marker=marker)
    current = await snapshot(cuts)
    new_index, inherited, new_tail = await parts(cuts, current)
    assert inherited == shared
    assert new_index != old_index
    assert new_tail != old_tail
    assert current.cleanup == pinned.cleanup

    assert (await collect_archive(cuts, START + GRACE)).status == CleanupStatus.WAITING
    assert not deleted
    assert len([item async for item in cuts.entries(legacy)]) == 257

    first = await collect_archive(cuts, START + 2 * GRACE)
    assert first == CleanupResult(status=CleanupStatus.COMPLETED, deleted=3)
    assert set(deleted) == set(original)
    assert len([item async for item in cuts.entries(pinned)]) == 257

    deleted.clear()
    second = await collect_archive(cuts, START + 4 * GRACE)
    assert second == CleanupResult(status=CleanupStatus.COMPLETED, deleted=2)
    assert set(deleted) == {old_index, old_tail}

    async with storage(str(cuts.archive.base_url).rstrip("/")) as client:
        cold = replace(cuts, archive=client, feed=client)
        restored = await cold.audit()
        assert restored.index == current.index
        assert len([item async for item in cold.entries(restored)]) == 258
        assert await parts(cold, restored) == [new_index, shared, new_tail]

    assert await collect_archive(cuts, START + 6 * GRACE) == CleanupResult(
        status=CleanupStatus.COMPLETED
    )


async def test_orphan_parts_are_reclaimed_only_in_their_own_scope(
    changefeed_cuts: ChangefeedCuts,
) -> None:
    cuts = changefeed_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    directory = cuts.page_store().directory
    neighbor = directory.rpartition("/")[0] + "/another"
    digest = "f" * 64
    other = [
        f"{neighbor}/page/{digest}",
        f"{directory}/page/{digest}.bak",
        f"{directory}/epoch/{1:020d}/index/extra",
        f"{directory}/unmanaged",
    ]
    orphan = f"{directory}/page/{digest}"
    for url in [*other, orphan]:
        (await cuts.archive.put(url, content=b"untouched")).raise_for_status()

    await collect_archive(cuts, START)
    assert (await collect_archive(cuts, START + 2 * GRACE)).deleted == 3
    assert (await cuts.archive.get(orphan)).status_code == 404
    for url in other:
        assert (await cuts.archive.get(url)).content == b"untouched"

    assert (await cuts.audit()).cut == Decimal(2)


async def test_restart_after_lost_seal_and_delete_responses(
    changefeed_cuts: ChangefeedCuts,
) -> None:
    cuts = changefeed_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)

    async def lose_ack(response: Response) -> None:
        request = response.request
        if request.method == "DELETE" or (
            request.method == "PUT" and str(request.url) == cuts.url
        ):
            response.raise_for_status()
            raise ReadTimeout("Lost cleanup response", request=request)

    cuts.archive.event_hooks["response"].append(lose_ack)
    with pytest.raises(ReadTimeout):
        await collect_archive(cuts, START)

    async with storage(str(cuts.archive.base_url).rstrip("/")) as client:
        resumed = replace(cuts, archive=client, feed=client)
        untimed = await snapshot(resumed)
        assert untimed.cleanup is not None
        assert untimed.cleanup.delete_after is None

        restart = START + 3 * GRACE
        result = await collect_archive(resumed, restart)
        assert result.status == CleanupStatus.SEALED
        timed = await snapshot(resumed)
        assert timed.cleanup == replace(untimed.cleanup, delete_after=restart + GRACE)
        assert (
            await collect_archive(resumed, restart + GRACE)
        ).status == CleanupStatus.WAITING

        with pytest.raises(ReadTimeout):
            await collect_archive(cuts, restart + 2 * GRACE)

        assert await snapshot(resumed) == timed
        retry = await collect_archive(resumed, restart + 2 * GRACE)
        assert retry == CleanupResult(status=CleanupStatus.COMPLETED, deleted=1)
        assert (await resumed.audit()).index == timed.index


@pytest.mark.parametrize(
    "damage",
    [
        "protected-index",
        "protected-page",
        "active-index",
        "active-page",
        "ready",
        "resolved",
        "version",
    ],
)
async def test_damage_stops_cleanup_before_the_first_delete(
    versioned_cuts: ChangefeedCuts, damage: str
) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await collect_archive(cuts, START)
    protected = await parts(cuts, await snapshot(cuts))

    await seed_changefeed(cuts, 1, 2)
    await cuts.confirm(cut=Decimal(3), marker=marker)
    current = await snapshot(cuts)
    active = await parts(cuts, current)
    urls = {
        "protected-index": protected[0],
        "protected-page": protected[1],
        "active-index": active[0],
        "active-page": active[1],
        "ready": cuts.url,
        "resolved": marker,
    }
    if damage == "version":
        first, _ = [entry async for entry in cuts.entries(current)]
        assert first.version_id
        response = await cuts.feed.delete(
            first.key, params={"versionId": first.version_id}
        )
    else:
        response = await cuts.archive.delete(urls[damage])

    response.raise_for_status()

    async def check_reads(request: Request) -> None:
        assert request.method == "GET"

    cuts.archive.event_hooks["request"].append(check_reads)
    with pytest.raises(InvalidArchiveCut):
        await collect_archive(cuts, START + 2 * GRACE)


@pytest.mark.parametrize("suspended", [False, True])
async def test_versioned_metadata_preserves_all_historical_roots(
    changefeed_cuts: ChangefeedCuts, suspended: bool
) -> None:
    cuts = changefeed_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await collect_archive(cuts, START)
    current = await snapshot(cuts)
    async with storage(cuts.checkpoint.rpartition("/")[0]) as client:
        await enable_versioning(client)
        if suspended:
            config = (
                b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                b"<Status>Suspended</Status></VersioningConfiguration>"
            )
            (
                await client.put("", params={"versioning": ""}, content=config)
            ).raise_for_status()

    async def check_reads(request: Request) -> None:
        assert request.method == "GET"

    cuts.archive.event_hooks["request"].append(check_reads)
    with pytest.raises(InvalidArchiveCut, match="Versioned"):
        await collect_archive(cuts, START + 2 * GRACE)

    assert await cuts.audit() == current


@pytest.mark.parametrize("during_sweep", [False, True])
async def test_full_temporary_disk_keeps_the_last_confirmed_manifest(
    changefeed_cuts: ChangefeedCuts,
    monkeypatch: pytest.MonkeyPatch,
    during_sweep: bool,
) -> None:
    cuts = changefeed_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    if during_sweep:
        await collect_archive(cuts, START)

    before = await cuts.audit()
    now = START + 2 * GRACE
    monkeypatch.setattr(pages, "CHUNK", 32)
    with (
        patch("tempfile.TemporaryFile", side_effect=OSError(ENOSPC, "Disk full")),
        pytest.raises(OSError) as error,
    ):
        await collect_archive(cuts, now)

    assert error.value.errno == ENOSPC
    assert await cuts.audit() == before
    retried = await collect_archive(cuts, now)
    if not during_sweep:
        assert retried.status == CleanupStatus.SEALED
        retried = await collect_archive(cuts, now + 2 * GRACE)

    assert retried == CleanupResult(status=CleanupStatus.COMPLETED, deleted=2)
    assert (await cuts.audit()).cut == before.cut


@pytest.mark.parametrize("with_expected", [True, False])
async def test_missing_root_cannot_restart_a_previously_sealed_namespace(
    changefeed_cuts: ChangefeedCuts, with_expected: bool
) -> None:
    cuts = changefeed_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await collect_archive(cuts, START)
    active = await cuts.audit()
    expected = {item.key: item.digest async for item in cuts.entries(active)}

    (await cuts.archive.delete(cuts.url)).raise_for_status()
    with pytest.raises(InvalidArchiveCut, match="epoch"):
        await cuts.confirm(
            cut=Decimal(3),
            marker=marker,
            files=expected if with_expected else None,
            initialize=not with_expected,
        )

    assert await cuts.pending(Decimal(1)) is None
    assert {item.key: item.digest async for item in cuts.entries(active)} == expected


@pytest.mark.skipif(
    os.getenv("GUILD_INVENTORY_COMPARISON") != "1",
    reason="Local archive comparison only",
)
async def test_archive_cleanup_request_counts(versioned_cuts: ChangefeedCuts) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 1024)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    calls: Counter[str] = Counter()

    async def record(response: Response) -> None:
        request = response.request
        calls[request.method] += 1
        if request.method == "GET":
            calls["received"] += int(response.headers.get("content-length", 0))
            if "/page/" in request.url.path:
                calls["pages"] += 1
            if request.url.path.endswith(".ndjson"):
                calls["bodies"] += 1

    def report(operation: str, started: float) -> None:
        print(operation, round(perf_counter() - started, 3), dict(calls))

    cuts.archive.event_hooks["response"].append(record)
    started = perf_counter()
    sealed = await collect_archive(cuts, START, page_size=100)
    report("seal-1024", started)
    assert sealed.status == CleanupStatus.SEALED
    assert calls["bodies"] == calls["DELETE"] == 0
    assert calls["pages"] == 4
    assert calls["PUT"] == 7

    calls.clear()
    started = perf_counter()
    await cuts.confirm(cut=Decimal(3), marker=marker)
    assert await cuts.next_cut(Decimal(2)) == Decimal(3)
    report("unchanged-1024", started)
    assert calls["GET"] == 24
    assert calls["bodies"] == 0
    assert calls["PUT"] == 1

    await seed_changefeed(cuts, 1024, 1025)
    calls.clear()
    started = perf_counter()
    await cuts.confirm(cut=Decimal(4), marker=marker)
    report("one-new-page", started)
    assert calls["bodies"] == 1
    assert calls["PUT"] == 3

    calls.clear()
    started = perf_counter()
    swept = await collect_archive(cuts, START + 2 * GRACE, page_size=100)
    report("sweep-1025", started)
    assert swept.deleted == calls["DELETE"] == 5
    assert calls["bodies"] == 0
    assert calls["PUT"] == 2
    assert calls["pages"] == 5
