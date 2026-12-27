from dataclasses import replace
from decimal import Decimal

import pytest
from httpx2 import ReadTimeout, Request, Response

from tests.factories.archive_cut.history.model import SnapshotRef
from tests.factories.archive_cut.history.reader import retention_of
from tests.factories.archive_cut.manifest import InvalidArchiveCut
from tests.factories.inventory_cleanup import CleanupStatus
from tests.factories.s3_inventory import storage
from tests.fixtures.archive_history import DAY, GRACE, LIFETIME, HistoryStand
from tests.fixtures.changefeed import seed_changefeed


async def old_snapshot(stand: HistoryStand) -> SnapshotRef:
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    first = await stand.history.latest()
    stand.clock.now += DAY
    await seed_changefeed(cuts, 1, 2)
    await cuts.confirm(cut=Decimal(3), marker=marker)
    stand.clock.now += LIFETIME
    return first


@pytest.mark.parametrize("pin_wins", [False, True])
async def test_only_one_side_decides_the_race_between_pin_and_expiry(
    history_stand: HistoryStand, pin_wins: bool
) -> None:
    stand = history_stand
    first = await old_snapshot(stand)
    cuts = stand.cuts

    async with storage(str(cuts.archive.base_url).rstrip("/")) as remote:
        stand.clock.attach(remote)
        other = replace(cuts, archive=remote, feed=remote)
        contender = replace(stand.collector, cuts=other)
        pins = replace(stand.pins, history=replace(stand.history, cuts=other))
        competing = []

        async def change_before_put(request: Request) -> None:
            if request.method != "PUT" or str(request.url) != cuts.url or competing:
                return

            competing.append(request.headers["if-match"])
            if pin_wins:
                pin_request = await pins.prepare(first, until=None)
                await pins.pin(pin_request)
            else:
                assert (await contender.run()).status == CleanupStatus.COMPLETED

        cuts.archive.event_hooks["request"].append(change_before_put)
        if pin_wins:
            assert (await stand.collector.run()).status == CleanupStatus.CONFLICT
            assert (await stand.collector.run()).status == CleanupStatus.COMPLETED
        else:
            with pytest.raises(InvalidArchiveCut, match="retired"):
                pin_request = await stand.pins.prepare(first, until=None)
                await stand.pins.pin(pin_request)

        assert len(competing) == 1

    stand.clock.now += 2 * GRACE
    await stand.collector.run()
    response = await cuts.archive.get(cuts.url, params={"versionId": first.version_id})
    assert response.status_code == (200 if pin_wins else 404)

    ready, _ = await stand.history.current()
    assert bool(retention_of(ready).pins) == pin_wins
    assert (await cuts.audit()).cut == 3


async def test_lost_pin_responses_do_not_duplicate_a_hold_or_revert_renewal(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    point = await old_snapshot(stand)
    writes = []

    async def lose_ack(response: Response) -> None:
        request = response.request
        if request.method == "PUT" and str(request.url) == stand.cuts.url:
            response.raise_for_status()
            writes.append(response.headers["x-amz-version-id"])
            raise ReadTimeout("Lost pin acknowledgement", request=request)

    stand.cuts.archive.event_hooks["response"].append(lose_ack)
    temporary_request = await stand.pins.prepare(point, until=stand.clock.now + DAY)
    temporary = await stand.pins.pin(temporary_request)
    updated = await stand.pins.renew(temporary, until=stand.clock.now + 2 * DAY)
    assert retention_of((await stand.history.current())[0]).pins == (updated,)
    await stand.pins.release(updated)
    await stand.pins.release(updated)
    assert not retention_of((await stand.history.current())[0]).pins
    assert len(set(writes)) == len(writes) == 3


async def test_lost_version_delete_restarts_from_the_remaining_graph(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    await old_snapshot(stand)
    await stand.collector.run()
    stand.clock.now += 2 * GRACE
    deleted = []

    async def lose_ack(response: Response) -> None:
        request = response.request
        if request.method == "DELETE":
            response.raise_for_status()
            deleted.append(request.url.params["versionId"])
            if len(deleted) == 1:
                assert str(request.url).partition("?")[0] == stand.cuts.url
                raise ReadTimeout("Lost delete acknowledgement", request=request)

    stand.cuts.archive.event_hooks["response"].append(lose_ack)
    with pytest.raises(ReadTimeout, match="delete"):
        await stand.collector.run()
    retry = await stand.collector.run()
    assert retry.deleted > 0
    assert len(set(deleted)) == len(deleted) == retry.deleted + 1
    assert (await stand.cuts.audit()).cut == 3


async def test_live_writer_retries_a_concurrent_pin_without_dropping_it(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    point = await old_snapshot(stand)
    cuts = stand.cuts
    marker = (await cuts.audit()).marker
    await seed_changefeed(cuts, 2, 3)
    attempts = []

    async with storage(str(cuts.archive.base_url).rstrip("/")) as remote:
        stand.clock.attach(remote)
        other = replace(cuts, archive=remote, feed=remote)
        pins = replace(stand.pins, history=replace(stand.history, cuts=other))

        async def add_pin(request: Request) -> None:
            if request.method == "PUT" and str(request.url) == cuts.url:
                attempts.append(request.headers["if-match"])
                if len(attempts) == 1:
                    pin_request = await pins.prepare(point, until=None)
                    await pins.pin(pin_request)

        cuts.archive.event_hooks["request"].append(add_pin)
        await cuts.confirm(cut=Decimal(4), marker=marker)

    assert len(set(attempts)) == 2
    ready = await cuts.audit()
    assert ready.cut == 4
    (pin,) = retention_of(ready).pins
    assert pin.target == point


async def test_last_write_lost_ack_is_confirmed_before_declaring_failure(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    point = await old_snapshot(stand)
    attempts = []

    async def lose_request(request: Request) -> None:
        if request.method != "PUT" or str(request.url) != stand.cuts.url:
            return

        attempts.append(request.headers["if-match"])
        if len(attempts) < 4:
            raise ReadTimeout("Lost request", request=request)

    async def lose_ack(response: Response) -> None:
        request = response.request
        if request.method == "PUT" and str(request.url) == stand.cuts.url:
            response.raise_for_status()
            raise ReadTimeout("Lost final response", request=request)

    hooks = stand.cuts.archive.event_hooks
    hooks["request"].append(lose_request)
    hooks["response"].append(lose_ack)
    pin_request = await stand.pins.prepare(point, until=None)
    pin = await stand.pins.pin(pin_request)
    assert len(attempts) == 4
    assert retention_of((await stand.history.current())[0]).pins == (pin,)


@pytest.mark.parametrize("during_planning", [False, True])
async def test_writer_can_advance_while_collector_checks_version_listing(
    history_stand: HistoryStand, during_planning: bool
) -> None:
    stand = history_stand
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    if not during_planning:
        await stand.collector.run()
        stand.clock.now += 2 * GRACE

    root_key = cuts.metadata().prefix + "ready.json"
    changed = []
    deleted = []

    async with storage(str(cuts.archive.base_url).rstrip("/")) as remote:
        stand.clock.attach(remote)
        other = replace(cuts, archive=remote, feed=remote)

        async def change_before_list(request: Request) -> None:
            if request.method == "DELETE":
                deleted.append(request.url)
            if request.url.params.get("prefix") != root_key or changed:
                return

            changed.append(request.url)
            await other.confirm(cut=Decimal(3), marker=marker)

        cuts.archive.event_hooks["request"].append(change_before_list)
        result = await stand.collector.run()
        assert result.status == CleanupStatus.CONFLICT
        assert result.deleted == 0
        assert not deleted
        assert len(changed) == 1

    retried = await stand.collector.run()
    expected = CleanupStatus.SEALED if during_planning else CleanupStatus.COMPLETED
    assert retried.status == expected
    assert (await stand.history.latest()).cut == 3
