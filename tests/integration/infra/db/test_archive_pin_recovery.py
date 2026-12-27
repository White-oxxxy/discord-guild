from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import pytest
from httpx2 import Request, Response
from msgspec import json

from tests.factories.archive_cut.cleanup import ArchiveCollector
from tests.factories.archive_cut.history.interruption import interrupt_pin
from tests.factories.archive_cut.history.model import PinRequest
from tests.factories.archive_cut.history.pins import SnapshotPins
from tests.factories.archive_cut.history.reader import ArchiveHistory, retention_of
from tests.factories.archive_cut.manifest import InvalidArchiveCut
from tests.factories.archive_cut.storage import ChangefeedCuts, ChangefeedJob, open_cuts
from tests.factories.s3_inventory import storage
from tests.fixtures.archive_history import DAY, GRACE, LIFETIME, HistoryStand
from tests.fixtures.changefeed import enable_versioning, seed_changefeed


@pytest.mark.parametrize("after_write", [False, True])
async def test_restart_reuses_the_saved_request_on_either_side_of_put(
    versioned_cuts: ChangefeedCuts, tmp_path: Path, after_write: bool
) -> None:
    cuts = versioned_cuts
    async with storage(cuts.checkpoint.rpartition("/")[0]) as client:
        await enable_versioning(client)

    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    collector = ArchiveCollector(cuts=cuts, grace=GRACE, history_lifetime=LIFETIME)
    await collector.run()

    endpoint = str(cuts.archive.base_url).rstrip("/")
    job = ChangefeedJob(
        endpoint=str(cuts.feed.base_url).rstrip("/"),
        job_id=cuts.origin.job_id,
        generation=cuts.origin.generation,
    )
    request_path = tmp_path / "restore-pin.json"
    await interrupt_pin(
        cuts.engine.url,
        endpoint,
        cuts.checkpoint,
        job,
        request_path,
        after_write=after_write,
    )

    saved = json.decode(request_path.read_bytes(), type=PinRequest)
    before = retention_of(await cuts.audit())
    assert before.pins == ((saved.pin,) if after_write else ())

    writes = []
    checks = []

    async def count(request: Request) -> None:
        if request.method == "PUT":
            writes.append(request.url)
        if request.method == "HEAD":
            checks.append(request.url)

    async with open_cuts(cuts.engine, endpoint, cuts.checkpoint, job) as restarted:
        restarted.archive.event_hooks["request"].append(count)
        restarted.feed.event_hooks["request"].append(count)
        history = ArchiveHistory(cuts=restarted)
        pins = SnapshotPins(history=history)

        assert await pins.pin(saved) == saved.pin
        current = await history.latest()
        assert await pins.pin(saved) == saved.pin
        assert await history.latest() == current
        assert len(writes) == len(checks) == (0 if after_write else 1)
        assert retention_of(await restarted.audit()).pins == (saved.pin,)
        assert len([item async for item in history.files(saved.pin.target)]) == 1

        await pins.release(saved.pin)
        released = await history.latest()
        with pytest.raises(InvalidArchiveCut, match="Stale"):
            await pins.pin(saved)

        assert await history.latest() == released
        assert not retention_of(await restarted.audit()).pins


@pytest.mark.parametrize("race", ["same", "independent", "conflict", "released"])
async def test_two_clients_racing_for_a_pin_recheck_the_winning_write(
    history_stand: HistoryStand, race: str
) -> None:
    stand = history_stand
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    target = await stand.history.latest()
    saved = await stand.pins.prepare(target, until=None)

    if race == "independent":
        local = await stand.pins.prepare(target, until=None)
    elif race == "conflict":
        local = replace(saved, pin=replace(saved.pin, expires_at=stand.clock.now + DAY))
    else:
        local = saved

    attempts = []
    statuses = []
    async with storage(str(cuts.archive.base_url).rstrip("/")) as remote:
        stand.clock.attach(remote)
        other = replace(cuts, archive=remote, feed=remote)
        contender = SnapshotPins(history=ArchiveHistory(cuts=other))

        async def change_before_first_write(request: Request) -> None:
            if request.method != "PUT" or str(request.url) != cuts.url:
                return

            attempts.append(request.headers["if-match"])
            if len(attempts) == 1:
                result = await contender.pin(saved)
                if race == "released":
                    await contender.release(result)

        async def count_writes(response: Response) -> None:
            request = response.request
            if request.method == "PUT" and str(request.url) == cuts.url:
                statuses.append(response.status_code)

        cuts.archive.event_hooks["request"].append(change_before_first_write)
        cuts.archive.event_hooks["response"].append(count_writes)

        if race == "conflict":
            with pytest.raises(InvalidArchiveCut, match="Conflicting"):
                await stand.pins.pin(local)
        elif race == "released":
            with pytest.raises(InvalidArchiveCut, match="Stale"):
                await stand.pins.pin(local)
        else:
            assert await stand.pins.pin(local) == local.pin

    active = retention_of(await cuts.audit()).pins
    assert statuses[0] in (409, 412)
    if race == "independent":
        assert statuses[1:] == [200]
        assert len(set(attempts)) == 2
        assert active == (saved.pin, local.pin)
    else:
        assert len(statuses) == 1
        assert active == (() if race == "released" else (saved.pin,))


async def test_expired_request_stays_closed_after_a_new_reader_takes_its_place(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    point = await stand.history.latest()
    short = await stand.pins.prepare(point, until=stand.clock.now + DAY)
    await stand.pins.pin(short)

    stand.clock.now += DAY
    other = await stand.pins.prepare(point, until=None)
    await stand.pins.pin(other)
    head = await stand.history.latest()

    with pytest.raises(InvalidArchiveCut, match="expiration"):
        await stand.pins.pin(short)

    assert await stand.pins.pin(other) == other.pin
    assert await stand.history.latest() == head
    assert retention_of(await cuts.audit()).pins == (other.pin,)


async def test_lost_renewal_and_release_can_be_replayed_by_a_new_client(
    history_stand: HistoryStand,
) -> None:
    stand = history_stand
    cuts = stand.cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    await stand.collector.run()
    target = await stand.history.latest()
    intent = await stand.pins.prepare(target, until=stand.clock.now + DAY)
    pin = await stand.pins.pin(intent)
    extended = stand.clock.now + 3 * DAY
    await stand.pins.renew(pin, until=extended)
    after_renewal = await stand.history.latest()

    async with storage(str(cuts.archive.base_url).rstrip("/")) as remote:
        stand.clock.attach(remote)
        other = replace(cuts, archive=remote, feed=remote)
        fresh = SnapshotPins(history=ArchiveHistory(cuts=other))
        renewed = await fresh.renew(pin, until=extended)
        assert renewed.id == pin.id
        assert renewed.expires_at == extended
        with pytest.raises(InvalidArchiveCut, match="Conflicting"):
            await fresh.pin(intent)
        with pytest.raises(InvalidArchiveCut, match="Stale"):
            await fresh.release(pin)

        assert await stand.history.latest() == after_renewal
        await fresh.release(renewed)

    after_release = await stand.history.latest()
    await stand.pins.release(renewed)
    with pytest.raises(InvalidArchiveCut, match="Stale"):
        await stand.pins.pin(intent)
    assert await stand.history.latest() == after_release
