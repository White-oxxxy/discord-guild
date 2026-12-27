import os
from collections import Counter
from dataclasses import replace
from decimal import Decimal
from time import perf_counter

import pytest
from httpx2 import Request, Response

from tests.factories.archive_cut.history.reader import retention_of
from tests.factories.archive_cut.layout import index_path, page_path, page_reference
from tests.factories.archive_cut.manifest import InvalidArchiveCut
from tests.factories.inventory_cleanup import CleanupStatus
from tests.factories.s3_inventory import storage
from tests.fixtures.archive_history import DAY, GRACE, LIFETIME, HistoryStand
from tests.fixtures.changefeed import seed_changefeed


async def test_pinned_history_survives_expiration_then_releases_old_versions(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    cuts = stand.cuts
    clock = stand.clock
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    assert (await stand.collector.run()).status == CleanupStatus.SEALED
    first = await stand.history.latest()
    pin_request = await stand.pins.prepare(first, until=None)
    pin = await stand.pins.pin(pin_request)
    original = [row async for row in stand.history.files(first)]

    clock.now += DAY
    await seed_changefeed(cuts, 1, 2)
    await cuts.confirm(cut=Decimal(3), marker=marker)
    second = await stand.history.latest()
    assert await stand.history.at_or_before(Decimal("2.5")) is not None

    clock.now += 2 * DAY
    await seed_changefeed(cuts, 2, 3)
    await cuts.confirm(cut=Decimal(4), marker=marker)
    latest = await stand.history.latest()
    clock.now = second.written_at + LIFETIME
    assert (await stand.collector.run()).status == CleanupStatus.COMPLETED
    ready, _ = await stand.history.current()
    assert retention_of(ready).before == second.written_at
    assert await stand.history.at_or_before(Decimal(2)) == first

    removals = []

    async def collect_deletes(request: Request) -> None:
        if request.method == "DELETE":
            assert request.headers["if-match"]
            assert "/history/" not in request.url.path
            removals.append(request.url.params["versionId"])

    cuts.archive.event_hooks["request"].append(collect_deletes)
    clock.now += GRACE
    assert (await stand.collector.run()).status == CleanupStatus.WAITING
    clock.now += GRACE
    swept = await stand.collector.run()
    assert swept.deleted == len(removals) > 0
    assert first.version_id not in removals
    assert [row async for row in stand.history.files(first)] == original

    await stand.pins.release(pin)
    with pytest.raises(InvalidArchiveCut, match="Expired"):
        await stand.history.open(first)

    clock.now += 2 * GRACE
    await stand.collector.run()
    assert first.version_id not in removals

    clock.now += 2 * GRACE
    await stand.collector.run()
    assert first.version_id in removals
    assert (
        await cuts.archive.get(cuts.url, params={"versionId": first.version_id})
    ).status_code == 404
    assert len([row async for row in stand.history.files(second)]) == 2
    assert len([row async for row in stand.history.files(latest)]) == 3
    assert (await cuts.audit()).cut == 4


async def test_renewal_expiry_and_independent_pins(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    clock = stand.clock
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    target = await stand.history.latest()
    temporary_request = await stand.pins.prepare(target, until=clock.now + 2 * DAY)
    temporary = await stand.pins.pin(temporary_request)
    permanent_request = await stand.pins.prepare(target, until=None)
    permanent = await stand.pins.pin(permanent_request)

    clock.now += DAY
    await cuts.confirm(cut=Decimal(3), marker=marker)
    extended = await stand.pins.renew(temporary, until=clock.now + LIFETIME + DAY)
    with pytest.raises(InvalidArchiveCut, match="Stale"):
        await stand.pins.release(temporary)

    clock.now += LIFETIME
    await stand.collector.run()
    ready, _ = await stand.history.current()
    assert retention_of(ready).protected == (target,)
    await stand.pins.release(permanent)
    await stand.pins.release(permanent)
    assert (await stand.history.open(target)).cut == 2

    clock.now += DAY
    with pytest.raises(InvalidArchiveCut, match="Expired"):
        await stand.history.open(target)
    with pytest.raises(InvalidArchiveCut, match="Stale"):
        await stand.pins.renew(extended, until=None)

    assert await stand.history.at_or_before(Decimal(2)) is None
    await stand.collector.run()
    assert not retention_of((await stand.history.current())[0]).pins


async def test_read_historical_data_and_marker_by_exact_version_after_replacement(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    point = await stand.history.latest()
    pin_request = await stand.pins.prepare(point, until=None)
    await stand.pins.pin(pin_request)
    (original,) = [row async for row in stand.history.files(point)]
    (entry,) = [item async for item in stand.history.entries(point)]
    assert entry.version_id

    (await cuts.feed.put(original[0], content=b"replacement")).raise_for_status()
    (await cuts.feed.put(marker, content=b'{"resolved":"1"}')).raise_for_status()
    with pytest.raises(InvalidArchiveCut, match="Changed resolved"):
        await cuts.audit()

    async with storage(str(cuts.archive.base_url).rstrip("/")) as remote:
        stand.clock.attach(remote)
        fresh = replace(stand.history, cuts=replace(cuts, feed=remote, archive=remote))
        assert [row async for row in fresh.files(point)] == [original]

    with pytest.raises(InvalidArchiveCut, match="identity"):
        await stand.history.open(replace(point, digest="e" * 64))

    (
        await cuts.feed.delete(entry.key, params={"versionId": entry.version_id})
    ).raise_for_status()
    with pytest.raises(InvalidArchiveCut, match="Missing historical"):
        _ = [row async for row in stand.history.files(point)]


async def test_versioned_sweep_removes_an_old_tail_but_keeps_the_shared_page(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    cuts = stand.cuts
    clock = stand.clock
    marker = await seed_changefeed(cuts, 0, 257)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    point = await stand.history.latest()
    pin_request = await stand.pins.prepare(point, until=None)
    pin = await stand.pins.pin(pin_request)
    original = await stand.history.open(point)
    index = original.index
    assert index
    pages = cuts.page_store()
    async with pages.open_index(index) as source:
        first = page_path(page_reference(source, index, 0), 0)
        tail = page_path(page_reference(source, index, 1), 1)

    bucket = pages.directory
    old = {}
    for key in (first, tail, index_path(index)):
        url = f"{bucket}/{key}"
        response = await cuts.archive.get(url)
        old[key] = response.headers["x-amz-version-id"]

    clock.now += DAY
    await seed_changefeed(cuts, 257, 258)
    await cuts.confirm(cut=Decimal(3), marker=marker)
    clock.now += 2 * GRACE
    await stand.collector.run()

    clock.now += LIFETIME
    await stand.collector.run()
    clock.now += 2 * GRACE
    await stand.collector.run()
    assert len([item async for item in stand.history.entries(point)]) == 257
    await stand.pins.release(pin)
    for _ in range(2):
        clock.now += 2 * GRACE
        await stand.collector.run()

    for key, version in old.items():
        response = await cuts.archive.get(
            f"{bucket}/{key}", params={"versionId": version}
        )
        assert response.status_code == (200 if key == first else 404)

    current = await cuts.audit()
    assert current.index and current.index.file_count == 258


@pytest.mark.skipif(
    os.getenv("GUILD_INVENTORY_COMPARISON") != "1",
    reason="Local archive comparison only",
)
@pytest.mark.parametrize("cuts_count", [16, 64])
async def test_history_request_counts(
    history_stand: HistoryStand, cuts_count: int
) -> None:
    stand = history_stand
    cuts = stand.cuts
    collector = replace(stand.collector, page_size=100)
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await collector.run()
    pin_request = await stand.pins.prepare(await stand.history.latest(), until=None)
    pin = await stand.pins.pin(pin_request)
    for position in range(1, cuts_count):
        stand.clock.now += GRACE
        await cuts.confirm(cut=Decimal(position + 2), marker=marker)

    calls: Counter[str] = Counter()

    async def record(response: Response) -> None:
        request = response.request
        calls[request.method] += 1
        if request.method != "GET":
            return

        path = request.url.path
        calls["received"] += int(response.headers.get("content-length", 0))
        if path.endswith("ready.json"):
            calls["roots"] += 1
        elif path.endswith(".RESOLVED"):
            calls["markers"] += 1
        elif path.endswith(".ndjson"):
            calls["bodies"] += 1
        elif "/page/" in path:
            calls["pages"] += 1
        elif "versions" in request.url.params:
            calls["lists"] += 1

    stand.clock.now += 2 * GRACE
    cuts.archive.event_hooks["response"].append(record)
    started = perf_counter()
    swept = await collector.run()
    elapsed = perf_counter() - started
    cuts.archive.event_hooks["response"].remove(record)
    print("history", cuts_count, round(elapsed, 3), dict(calls))

    assert swept.status == CleanupStatus.COMPLETED
    assert swept.deleted == calls["DELETE"] == 0
    assert calls["bodies"] == 0
    assert calls["pages"] == 2
    assert calls["markers"] == 1
    assert calls["roots"] == cuts_count + 4
    assert calls["PUT"] == 2
    assert (await stand.history.latest()).cut == cuts_count + 1
    assert (await stand.history.open(pin.target)).cut == 2
