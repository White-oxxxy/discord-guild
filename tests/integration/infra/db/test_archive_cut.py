from dataclasses import replace
from decimal import Decimal
from uuid import uuid4

import pytest
from httpx2 import ReadTimeout, Request, Response

from tests.factories.archive_cut.listing import archive_objects
from tests.factories.archive_cut.manifest import InvalidArchiveCut
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.block_history import timestamp
from tests.factories.inventory_checkpoint import read_checkpoint
from tests.factories.inventory_refresh import InventoryRefresher
from tests.factories.inventory_writer import InventoryWriter, WriterStatus
from tests.fixtures.changefeed import ChangefeedFiles


async def test_archive_listing_keeps_only_the_last_marker_across_pages(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
) -> None:
    cuts = changefeed_cuts
    directory = changefeed_files.marker.rpartition("/")[0]
    for sequence in range(4, 10):
        key = f"{directory}/{sequence:05d}.RESOLVED"
        (await cuts.feed.put(key, content=b"{}")).raise_for_status()

    marker = None
    keys = []
    async for item in archive_objects(cuts.feed, cuts.origin.generation, page_size=2):
        if item.key.endswith(".RESOLVED"):
            marker = item.key
        else:
            keys.append(item.key)

    assert marker == f"{directory}/00009.RESOLVED"
    assert keys == sorted(changefeed_files.files)


async def test_writer_waits_without_a_newer_confirmed_cut(
    inventory_refresher: InventoryRefresher,
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
) -> None:
    worker = inventory_refresher
    cuts = changefeed_cuts
    files = changefeed_files
    writer = await InventoryWriter.start(
        engine=worker.engine,
        client=worker.client,
        checkpoint=worker.checkpoint,
        read_cut=cuts.next_cut,
    )
    before, _ = await read_checkpoint(worker.client, worker.checkpoint)
    writer.request(await timestamp(worker.engine), rebuild=True)
    assert await writer.run_once() == WriterStatus.WAITING_FOR_CUT

    await cuts.confirm(cut=before.cut, marker=files.marker, files=files.files)
    assert await writer.run_once() == WriterStatus.WAITING_FOR_CUT
    assert (await read_checkpoint(worker.client, worker.checkpoint))[0] == before

    allowed = await timestamp(worker.engine)
    await cuts.confirm(cut=allowed, marker=files.marker, files=files.files)
    assert await writer.run_once() == WriterStatus.VERIFIED
    assert await writer.run_once() == WriterStatus.IDLE

    latest, _ = await read_checkpoint(worker.client, worker.checkpoint)
    assert latest.cut == latest.last_full_cut == allowed


@pytest.mark.parametrize(
    ("damage", "reason"),
    [
        ("remove", "Missing changefeed file"),
        ("overwrite", "Changed changefeed file"),
        ("remove_marker", "Missing resolved marker"),
        ("replace_marker", "Changed resolved marker"),
        ("invalid_json", "Invalid changefeed manifest"),
    ],
)
async def test_damaged_archive_never_advances_inventory(
    inventory_refresher: InventoryRefresher,
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
    damage: str,
    reason: str,
) -> None:
    worker = inventory_refresher
    cuts = changefeed_cuts
    files = changefeed_files
    allowed = await timestamp(worker.engine)
    await cuts.confirm(cut=allowed, marker=files.marker, files=files.files)

    writer = await InventoryWriter.start(
        engine=worker.engine,
        client=worker.client,
        checkpoint=worker.checkpoint,
        read_cut=cuts.next_cut,
    )
    before, _ = await read_checkpoint(worker.client, worker.checkpoint)

    key = next(iter(files.files))
    if damage in ("remove_marker", "replace_marker"):
        key = files.marker
    elif damage == "invalid_json":
        key = cuts.url

    original = await cuts.feed.get(key)
    original.raise_for_status()
    if damage in ("remove", "remove_marker"):
        (await cuts.feed.delete(key)).raise_for_status()
    else:
        body = (
            b'{"resolved":"9223372036854775806"}'
            if damage == "replace_marker"
            else b"damaged"
        )
        (await cuts.feed.put(key, content=body)).raise_for_status()

    with pytest.raises(InvalidArchiveCut, match=reason):
        await writer.run_once()

    assert (await read_checkpoint(worker.client, worker.checkpoint))[0] == before

    (await cuts.feed.put(key, content=original.content)).raise_for_status()
    assert await writer.run_once() == WriterStatus.VERIFIED
    assert (await read_checkpoint(worker.client, worker.checkpoint))[0].cut == allowed


async def test_archive_cannot_change_generation_or_lose_confirmed_files(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
) -> None:
    cuts = changefeed_cuts
    files = changefeed_files
    partial = files.files.copy()
    missing, _ = partial.popitem()
    with pytest.raises(InvalidArchiveCut, match="Incomplete"):
        await cuts.confirm(cut=Decimal(2), marker=files.marker, files=partial)

    assert await cuts.latest(Decimal(1)) is None
    await cuts.confirm(cut=Decimal(2), marker=files.marker, files=files.files)

    other = replace(cuts, origin=replace(cuts.origin, generation=uuid4()))
    with pytest.raises(InvalidArchiveCut, match="origin"):
        await other.latest(Decimal(1))

    (await cuts.feed.delete(missing)).raise_for_status()
    with pytest.raises(InvalidArchiveCut, match="previously confirmed"):
        await cuts.confirm(cut=Decimal(3), marker=files.marker, files=partial)

    with pytest.raises(InvalidArchiveCut, match="Missing changefeed file"):
        await cuts.latest(Decimal(1))


async def test_lost_confirmation_response_is_recovered_without_another_put(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
) -> None:
    cuts = changefeed_cuts
    files = changefeed_files
    writes = []

    async def lose_response(response: Response) -> None:
        request = response.request
        if request.method == "PUT" and str(request.url) == cuts.url:
            writes.append(response.status_code)
            raise ReadTimeout("Lost confirmation", request=request)

    cuts.archive.event_hooks["response"].append(lose_response)
    for _ in range(2):
        await cuts.confirm(cut=Decimal(2), marker=files.marker, files=files.files)

    assert writes == [200]
    assert await cuts.next_cut(Decimal(1)) == Decimal(2)
    assert await cuts.next_cut(Decimal(2)) is None

    with pytest.raises(InvalidArchiveCut, match="regressed"):
        await cuts.latest(Decimal(3))


@pytest.mark.parametrize("existing", [False, True])
async def test_delayed_confirmation_never_replaces_a_newer_cut(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
    existing: bool,
) -> None:
    cuts = changefeed_cuts
    files = changefeed_files
    if existing:
        await cuts.confirm(cut=Decimal(2), marker=files.marker, files=files.files)

    async def confirm_newer(request: Request) -> None:
        if request.method != "PUT" or str(request.url) != cuts.url:
            return

        cuts.archive.event_hooks["request"].remove(confirm_newer)
        await cuts.confirm(cut=Decimal(4), marker=files.marker, files=files.files)

    cuts.archive.event_hooks["request"].append(confirm_newer)
    with pytest.raises(InvalidArchiveCut, match="Unconfirmed"):
        await cuts.confirm(cut=Decimal(3), marker=files.marker, files=files.files)

    with pytest.raises(InvalidArchiveCut, match="Stale"):
        await cuts.confirm(cut=Decimal(3), marker=files.marker, files=files.files)

    assert await cuts.next_cut(Decimal(1)) == Decimal(4)
