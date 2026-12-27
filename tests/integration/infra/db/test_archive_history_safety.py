from dataclasses import replace
from decimal import Decimal
from uuid import uuid7

import pytest
from httpx2 import Request

from tests.factories.archive_cut.history.model import MAX_PINS, SnapshotPin
from tests.factories.archive_cut.history.reader import retention_of
from tests.factories.archive_cut.layout import index_path
from tests.factories.archive_cut.manifest import InvalidArchiveCut
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.inventory_cleanup import CleanupStatus
from tests.fixtures.archive_history import (
    DAY,
    GRACE,
    LIFETIME,
    HistoryStand,
    versioned_history,
)
from tests.fixtures.changefeed import enable_versioning, seed_changefeed


@pytest.mark.parametrize("damage", ["pin", "duplicate", "delete-marker", "page"])
async def test_missing_pin_or_invalid_metadata_stops_before_the_first_delete(
    history_stand: HistoryStand, damage: str
) -> None:
    stand = history_stand
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    point = await stand.history.latest()
    pin_request = await stand.pins.prepare(point, until=None)
    pin = await stand.pins.pin(pin_request)
    original = await stand.history.open(point)
    assert original.index is not None
    url = f"{cuts.page_store().directory}/{index_path(original.index)}"

    stand.clock.now += DAY
    await seed_changefeed(cuts, 1, 2)
    await cuts.confirm(cut=Decimal(3), marker=marker)
    await stand.collector.run()
    stand.clock.now += LIFETIME
    await stand.collector.run()
    stand.clock.now += 2 * GRACE
    current = await stand.history.latest()

    if damage == "pin":
        result = await cuts.archive.delete(
            cuts.url, params={"versionId": point.version_id}
        )
    elif damage == "duplicate":
        result = await cuts.archive.put(
            url, content=(await cuts.archive.get(url)).content
        )
    elif damage == "delete-marker":
        result = await cuts.archive.delete(url)
    else:
        version = (await cuts.archive.get(url)).headers["x-amz-version-id"]
        result = await cuts.archive.delete(url, params={"versionId": version})

    result.raise_for_status()
    attempts = []

    async def record(request: Request) -> None:
        if request.method in ("PUT", "DELETE"):
            attempts.append(request.url)

    cuts.archive.event_hooks["request"].append(record)
    with pytest.raises(InvalidArchiveCut):
        await stand.collector.run()

    assert not attempts
    assert await stand.history.latest() == current
    assert retention_of(await cuts.audit()).pins == (pin,)


@pytest.mark.parametrize("metadata", [False, True])
async def test_suspension_stops_publication_and_cleanup(
    history_stand: HistoryStand, metadata: bool
) -> None:
    stand = history_stand
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    point = await stand.history.latest()
    stand.clock.now += 2 * GRACE

    url = cuts.metadata().bucket if metadata else ""
    payload = (
        b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        b"<Status>Suspended</Status></VersioningConfiguration>"
    )
    reply = await cuts.archive.put(url, params={"versioning": ""}, content=payload)
    reply.raise_for_status()

    with pytest.raises(InvalidArchiveCut, match="versioning"):
        await stand.collector.run()
    with pytest.raises(InvalidArchiveCut, match="versioning"):
        await cuts.confirm(cut=Decimal(3), marker=marker)
    with pytest.raises(InvalidArchiveCut, match="versioning"):
        pin_request = await stand.pins.prepare(point, until=None)
        await stand.pins.pin(pin_request)

    root, response = await cuts.read_manifest()
    assert root and root.cut == 2
    assert response.headers["x-amz-version-id"] == point.version_id


@pytest.mark.parametrize("missing", ["marker", "data", "metadata"])
async def test_enable_versioning_late_does_not_authorize_legacy_objects(
    changefeed_cuts: ChangefeedCuts, missing: str
) -> None:
    cuts = changefeed_cuts
    if missing == "metadata":
        await enable_versioning(cuts.feed)

    marker = await seed_changefeed(cuts, 0, 1)
    if missing == "metadata":
        await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
        stand = await versioned_history(cuts)
    else:
        await enable_versioning(cuts.feed)
        if missing == "data":
            (
                await cuts.feed.put(marker, content=b'{"resolved":"9999"}')
            ).raise_for_status()

        stand = await versioned_history(cuts)
        await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)

    original, _ = await cuts.read_manifest()
    with pytest.raises(InvalidArchiveCut, match="version"):
        await stand.collector.run()
    assert (await cuts.read_manifest())[0] == original


async def test_history_cannot_be_disabled_or_silently_shortened(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    marker = await seed_changefeed(stand.cuts, 0, 1)
    await stand.cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    point = await stand.history.latest()

    for lifetime in (None, DAY, LIFETIME + DAY):
        with pytest.raises(InvalidArchiveCut, match="retention policy"):
            await replace(stand.collector, history_lifetime=lifetime).run()

    assert await stand.history.latest() == point


async def test_pin_limit_never_evicts_an_existing_reader(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    target = await stand.history.latest()
    ready, response = await stand.history.current()
    assert ready.cleanup
    pins = tuple(
        SnapshotPin(id=uuid7(), target=target, expires_at=None) for _ in range(MAX_PINS)
    )
    full = replace(retention_of(ready), revision=uuid7(), pins=pins)
    proposed = replace(ready, cleanup=replace(ready.cleanup, history=full))
    assert await cuts.publish_manifest(proposed, response)

    with pytest.raises(InvalidArchiveCut, match="limit"):
        pin_request = await stand.pins.prepare(target, until=None)
        await stand.pins.pin(pin_request)

    assert retention_of((await stand.history.current())[0]).pins == pins
    await stand.pins.release(pins[0])
    replacement_request = await stand.pins.prepare(target, until=None)
    replacement = await stand.pins.pin(replacement_request)
    assert retention_of((await stand.history.current())[0]).pins == (
        *pins[1:],
        replacement,
    )


async def test_boundary_includes_the_last_older_cut_and_all_same_second_writes(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()

    stand.clock.now += DAY
    await cuts.confirm(cut=Decimal(3), marker=marker)
    previous = await stand.history.latest()
    await cuts.confirm(cut=Decimal(4), marker=marker)
    tied = await stand.history.latest()

    stand.clock.now += 3 * DAY
    await cuts.confirm(cut=Decimal(5), marker=marker)
    stand.clock.now = previous.written_at + LIFETIME + DAY
    await stand.collector.run()
    assert (
        retention_of((await stand.history.current())[0]).before == previous.written_at
    )
    stand.clock.now += 2 * GRACE
    result = await stand.collector.run()
    assert result.status == CleanupStatus.COMPLETED
    assert result.deleted > 0
    assert await stand.history.at_or_before(Decimal(2)) is None
    assert await stand.history.at_or_before(Decimal(3)) == previous
    assert await stand.history.at_or_before(Decimal("4.1")) == tied
    assert (await stand.history.latest()).cut == 5


async def test_current_marker_cannot_replace_a_missing_historical_marker(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    cuts = stand.cuts
    first = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=first, initialize=True)
    await stand.collector.run()
    original = await cuts.audit()
    assert original.marker_version is not None

    second = first.replace("999999.RESOLVED", "1000000.RESOLVED")
    (await cuts.feed.put(second, content=b'{"resolved":"10000"}')).raise_for_status()
    stand.clock.now += DAY
    await cuts.confirm(cut=Decimal(3), marker=second)
    (
        await cuts.feed.delete(first, params={"versionId": original.marker_version})
    ).raise_for_status()

    head = await stand.history.latest()
    with pytest.raises(InvalidArchiveCut, match="Missing resolved marker"):
        await stand.collector.run()

    assert await stand.history.latest() == head
    assert (await cuts.audit()).cut == 3
