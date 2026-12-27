import os
from collections import Counter
from decimal import Decimal
from hashlib import sha256
from time import perf_counter

import pytest
from httpx2 import ReadTimeout, Request, Response
from msgspec import json

from tests.factories.archive_cut.listing import archive_objects
from tests.factories.archive_cut.manifest import (
    InvalidArchiveCut,
    ReadyCut,
    archive_prefix,
)
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.s3_inventory import storage
from tests.fixtures.changefeed import (
    ChangefeedFiles,
    enable_versioning,
    seed_changefeed,
)


@pytest.mark.skipif(
    os.getenv("GUILD_INVENTORY_COMPARISON") != "1",
    reason="Local archive comparison only",
)
@pytest.mark.parametrize("versioned", [True, False], ids=["versioned", "unversioned"])
async def test_archive_request_counts_across_pages_and_restart(
    changefeed_cuts: ChangefeedCuts,
    inventory_archive: tuple[str, str],
    versioned: bool,
) -> None:
    cuts = changefeed_cuts
    if versioned:
        await enable_versioning(cuts.feed)

    marker = await seed_changefeed(cuts, 0, 1000)
    calls: Counter[str] = Counter()
    rechecked = 0 if versioned else 1000

    async def record(response: Response) -> None:
        request = response.request
        assert request.method in ("GET", "PUT")

        path = request.url.path
        if path.endswith(".ndjson"):
            kind = "data"
        elif "versions" in request.url.params:
            kind = "list"
        elif "list-type" in request.url.params:
            kind = "metadata-list"
        elif path.endswith("ready.json"):
            kind = "root"
        elif path.endswith(".RESOLVED"):
            kind = "marker"
        else:
            kind = path.split("/")[-2]

        calls[request.method] += 1
        calls[f"{request.method}-{kind}"] += 1
        if request.method == "GET":
            calls["received"] += int(response.headers.get("content-length", 0))

    def report(
        operation: str, started: float, *, data: int, metadata: int, puts: int = 0
    ) -> None:
        elapsed = round(perf_counter() - started, 3)
        print(f"versioned={versioned}", operation, elapsed, dict(calls))
        assert calls["GET-data"] == data
        assert calls["GET"] == data + metadata
        assert calls["PUT"] == puts
        calls.clear()

    cuts.feed.event_hooks["response"].append(record)
    started = perf_counter()
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    assert calls["PUT-page"] == 4
    assert calls["PUT-index"] == calls["PUT-root"] == 1
    assert calls["GET-metadata-list"] == 1
    report("initial-1000", started, data=1000, metadata=7, puts=6)

    started = perf_counter()
    await cuts.confirm(cut=Decimal(3), marker=marker)
    assert calls["PUT-root"] == 1
    report("unchanged-1000", started, data=rechecked, metadata=11, puts=1)

    started = perf_counter()
    assert await cuts.next_cut(Decimal(2)) == Decimal(3)
    assert calls["GET-page"] == calls["GET-list"] == 4
    report("read-1000", started, data=rechecked, metadata=11)

    await seed_changefeed(cuts, 1000, 1024)
    calls.clear()
    started = perf_counter()
    await cuts.confirm(cut=Decimal(4), marker=marker)
    assert calls["PUT-page"] == calls["PUT-index"] == calls["PUT-root"] == 1
    report("append-24", started, data=rechecked + 24, metadata=12, puts=3)

    endpoint, checkpoint = inventory_archive
    async with storage(endpoint) as reader:
        cold = await ChangefeedCuts.open(
            engine=cuts.engine,
            feed=reader,
            archive=reader,
            checkpoint=checkpoint,
            job_id=cuts.origin.job_id,
            generation=cuts.origin.generation,
        )
        reader.event_hooks["response"].append(record)
        started = perf_counter()
        ready = await cold.latest(Decimal(3))
        assert ready is not None and ready.index is not None
        assert ready.index.file_count == 1024
        assert ready.files is None
        assert len(json.encode(ready)) < 1024
        assert calls["GET-page"] == 4
        report("cold-1024", started, data=0 if versioned else 1024, metadata=12)

        started = perf_counter()
        assert await cold.audit() == ready
        report("audit-1024", started, data=1024, metadata=12)


async def test_legacy_manifest_migrates_without_changing_the_cut(
    changefeed_cuts: ChangefeedCuts,
    changefeed_files: ChangefeedFiles,
) -> None:
    cuts = changefeed_cuts
    legacy = ReadyCut(
        format_version=1,
        origin=cuts.origin,
        cut=Decimal(2),
        marker=changefeed_files.marker,
        resolved=Decimal("9223372036854775807.0000000000"),
        files=changefeed_files.files,
    )
    body = json.decode(json.encode(legacy))
    del body["index"]
    (await cuts.archive.put(cuts.url, content=json.encode(body))).raise_for_status()
    assert await cuts.latest(Decimal(1)) == legacy

    await cuts.confirm(cut=legacy.cut, marker=legacy.marker)
    upgraded = await cuts.latest(Decimal(1))
    assert upgraded is not None
    assert upgraded.format_version == 2
    assert upgraded.cut == legacy.cut
    assert upgraded.index is not None and upgraded.index.file_count == 2
    assert {
        item.key: item.digest async for item in cuts.entries(upgraded)
    } == legacy.files


@pytest.mark.parametrize("damage", ["delete", "replace", "same_bytes"])
async def test_changed_version_cannot_reuse_a_checksum(
    versioned_cuts: ChangefeedCuts, damage: str
) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 2)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    ready = await cuts.latest(Decimal(1))
    assert ready is not None
    entries = [item async for item in cuts.entries(ready)]
    original = entries[0]
    assert original.version_id is not None

    if damage == "delete":
        (await cuts.feed.delete(original.key)).raise_for_status()
    else:
        body = b"different"
        if damage == "same_bytes":
            body = (await cuts.feed.get(original.key)).content
        (await cuts.feed.put(original.key, content=body)).raise_for_status()

    with pytest.raises(InvalidArchiveCut):
        await cuts.latest(Decimal(1))
    with pytest.raises(InvalidArchiveCut):
        await cuts.confirm(cut=Decimal(3), marker=marker)

    assert await cuts.pending(Decimal(1)) == ready

    pinned = await cuts.feed.get(
        original.key, params={"versionId": original.version_id}
    )
    pinned.raise_for_status()
    assert pinned.headers["x-amz-version-id"] == original.version_id
    assert sha256(pinned.content).hexdigest() == original.digest


@pytest.mark.parametrize("page_size", [1, 2, 3])
async def test_version_pagination_does_not_revive_a_deleted_key(
    versioned_cuts: ChangefeedCuts, page_size: int
) -> None:
    cuts = versioned_cuts
    prefix = f"{archive_prefix(cuts.origin.generation)}2026-12-27/"
    first, removed, last = (f"{prefix}{i}-domain_events-1.ndjson" for i in range(3))
    for value in (b"one", b"two", b"three"):
        for key in (first, removed):
            (await cuts.feed.put(key, content=value)).raise_for_status()

    (await cuts.feed.delete(removed)).raise_for_status()
    (await cuts.feed.put(last, content=b"last")).raise_for_status()
    current = (await cuts.feed.get(first)).headers["x-amz-version-id"]

    entries = [
        item
        async for item in archive_objects(
            cuts.feed, cuts.origin.generation, page_size=page_size
        )
    ]
    assert [entry.key for entry in entries] == [first, last]
    assert entries[0].version_id == current


async def test_version_change_between_listing_and_download_is_detected(
    versioned_cuts: ChangefeedCuts,
) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 1)

    async def replace_before_get(request: Request) -> None:
        if request.url.path.endswith(".ndjson"):
            cuts.feed.event_hooks["request"].remove(replace_before_get)
            (
                await cuts.feed.put(str(request.url), content=b"replacement")
            ).raise_for_status()

    cuts.feed.event_hooks["request"].append(replace_before_get)
    with pytest.raises(InvalidArchiveCut, match="during verification"):
        await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)

    assert await cuts.pending(Decimal(1)) is None


@pytest.mark.parametrize("part", ["page", "index"])
@pytest.mark.parametrize("damage", ["delete", "replace"])
async def test_corrupted_inventory_part_blocks_reads_and_updates(
    versioned_cuts: ChangefeedCuts, part: str, damage: str
) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 3)
    written = []

    async def record(request: Request) -> None:
        if request.method == "PUT" and f"/{part}/" in request.url.path:
            written.append(str(request.url))

    cuts.archive.event_hooks["request"].append(record)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    (url,) = written
    pointer = await cuts.pending(Decimal(1))
    if damage == "delete":
        (await cuts.archive.delete(url)).raise_for_status()
    else:
        (await cuts.archive.put(url, content=b"bad")).raise_for_status()

    with pytest.raises(InvalidArchiveCut, match=part):
        await cuts.latest(Decimal(1))
    with pytest.raises(InvalidArchiveCut, match=part):
        await cuts.confirm(cut=Decimal(3), marker=marker)

    assert await cuts.pending(Decimal(1)) == pointer


@pytest.mark.parametrize("part", ["page", "index"])
async def test_immutable_metadata_put_recovers_loss_of_response(
    versioned_cuts: ChangefeedCuts, part: str
) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 2)
    responses = []

    async def lose_response(response: Response) -> None:
        request = response.request
        if request.method == "PUT" and f"/{part}/" in request.url.path:
            responses.append(response.status_code)
            raise ReadTimeout("Lost staging response", request=request)

    cuts.archive.event_hooks["response"].append(lose_response)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    assert responses == [200]
    assert await cuts.next_cut(Decimal(1)) == Decimal(2)


async def test_unpublished_parts_do_not_change_recovery_and_can_be_reused(
    versioned_cuts: ChangefeedCuts,
) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    previous = await cuts.latest(Decimal(1))
    await seed_changefeed(cuts, 1, 2)

    async def stop_before_commit(request: Request) -> None:
        if request.method == "PUT" and str(request.url) == cuts.url:
            cuts.archive.event_hooks["request"].remove(stop_before_commit)
            raise ReadTimeout("Stopped before commitment", request=request)

    cuts.archive.event_hooks["request"].append(stop_before_commit)
    with pytest.raises(InvalidArchiveCut, match="Unconfirmed"):
        await cuts.confirm(cut=Decimal(3), marker=marker)

    assert await cuts.latest(Decimal(1)) == previous
    await cuts.confirm(cut=Decimal(3), marker=marker)
    current = await cuts.audit()
    assert current.index is not None
    assert current.index.file_count == 2
    assert current.cut == Decimal(3)


async def test_concurrent_insert_behind_listing_cursor_waits_for_the_next_cut(
    versioned_cuts: ChangefeedCuts,
) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 257)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    prefix = f"{archive_prefix(cuts.origin.generation)}2026-12-27/"
    late = f"{prefix}000000a-domain_events-1.ndjson"

    async def insert_before_second_page(request: Request) -> None:
        if "key-marker" in request.url.params:
            cuts.feed.event_hooks["request"].remove(insert_before_second_page)
            (await cuts.feed.put(late, content=b"later")).raise_for_status()

    cuts.feed.event_hooks["request"].append(insert_before_second_page)
    await cuts.confirm(cut=Decimal(3), marker=marker)
    earlier = await cuts.latest(Decimal(2))
    assert earlier is not None and earlier.index is not None
    assert earlier.index.file_count == 257

    await cuts.confirm(cut=Decimal(4), marker=marker)
    latest = await cuts.latest(Decimal(3))
    assert latest is not None and latest.index is not None
    assert latest.index.file_count == 258
    assert late in [entry.key async for entry in cuts.entries(latest)]
    assert late not in [entry.key async for entry in cuts.entries(earlier)]


async def test_streaming_confirmation_does_not_recreate_a_missing_root(
    versioned_cuts: ChangefeedCuts,
) -> None:
    cuts = versioned_cuts
    marker = await seed_changefeed(cuts, 0, 1)
    await cuts.confirm(cut=Decimal(2), marker=marker, initialize=True)
    (await cuts.archive.delete(cuts.url)).raise_for_status()

    with pytest.raises(InvalidArchiveCut, match="Missing previous"):
        await cuts.confirm(cut=Decimal(3), marker=marker)

    assert await cuts.pending(Decimal(1)) is None
