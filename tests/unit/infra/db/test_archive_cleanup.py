from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
from io import BytesIO
from uuid import UUID

import pytest
from httpx2 import AsyncClient, MockTransport, Request, Response
from msgspec import json

from tests.factories.archive_cut.cleanup import validate_references
from tests.factories.archive_cut.layout import (
    PageReference,
    encode_reference,
    index_path,
    page_path,
    page_reference,
)
from tests.factories.archive_cut.manifest import (
    MAX_EPOCH,
    ArchiveFile,
    ArchiveOrigin,
    ArchiveWindow,
    InvalidArchiveCut,
    PageIndex,
    ReadyCut,
    archive_prefix,
    encode_manifest,
    validate_manifest,
)
from tests.factories.archive_cut.objects import ArchiveObjects, eligible
from tests.factories.archive_cut.pages import ArchivePages

ORIGIN = ArchiveOrigin(
    cluster_id=UUID(int=1),
    database_id=11,
    generation=UUID(int=2),
    job_id=12,
    bucket="/feed/",
    scope="a" * 64,
)
PREFIX = f"{ORIGIN.scope}/"
ROOT = f"https://storage.test/receipts/{PREFIX}ready.json"
FIRST = PageReference(epoch=1, digest="1" * 64)
LAST = PageReference(epoch=2, digest="2" * 64)
INDEX = PageIndex(digest="3" * 64, file_count=258, epoch=2)
MARKS = encode_reference(FIRST) + encode_reference(LAST)
WINDOW = ArchiveWindow(
    open_epoch=3, protected=INDEX, delete_after=datetime(2026, 12, 27, tzinfo=UTC)
)
READY = ReadyCut(
    format_version=3,
    origin=ORIGIN,
    cut=Decimal("101.0000000001"),
    resolved=Decimal("101.0000000002"),
    marker=f"{archive_prefix(ORIGIN.generation)}2026-12-27/00003.RESOLVED",
    index=INDEX,
    cleanup=WINDOW,
)


def test_cleanup_round_trip_preserves_the_window_and_previous_wire_format() -> None:
    for root in (
        READY,
        replace(READY, format_version=2, index=replace(INDEX, epoch=0), cleanup=None),
    ):
        payload = encode_manifest(root)
        recovered = json.decode(payload, type=ReadyCut)
        validate_manifest(recovered, ORIGIN)
        assert recovered == root

        if root.format_version == 2:
            assert b'"cleanup"' not in payload
            assert b'"epoch"' not in payload


@pytest.mark.parametrize(
    "root",
    [
        replace(READY, format_version=2),
        replace(READY, format_version=2, cleanup=None),
        replace(READY, cleanup=None),
        replace(READY, index=None),
        replace(READY, index=replace(INDEX, epoch=4)),
        replace(READY, index=replace(INDEX, digest="b" * 64)),
        replace(READY, index=replace(INDEX, epoch=3, file_count=257)),
        replace(READY, cleanup=replace(WINDOW, protected=replace(INDEX, epoch=0))),
        replace(READY, cleanup=replace(WINDOW, open_epoch=2)),
        replace(READY, cleanup=replace(WINDOW, open_epoch=MAX_EPOCH + 1)),
        replace(READY, cleanup=replace(WINDOW, delete_after=datetime(2026, 12, 27))),
        replace(
            READY,
            cleanup=replace(
                WINDOW,
                delete_after=datetime(
                    2026, 12, 27, tzinfo=timezone(timedelta(hours=3))
                ),
            ),
        ),
    ],
)
def test_invalid_root_cannot_authorize_deletion(root: ReadyCut) -> None:
    with pytest.raises(InvalidArchiveCut):
        validate_manifest(root, ORIGIN)


@pytest.mark.parametrize(
    "key",
    [
        page_path(FIRST, 0),
        page_path(LAST, 1),
        index_path(INDEX),
        page_path(replace(FIRST, epoch=3), 0),
        index_path(replace(INDEX, epoch=4)),
        "ready.json",
        "latest.json",
        "page/bad",
        "page/" + "A" * 64,
        "foreign/" + index_path(INDEX),
        f"epoch/2/page/{0:020d}-{FIRST.digest}",
        f"epoch/{0:020d}/index/{INDEX.digest}",
        page_path(FIRST, 1) + "/extra",
    ],
)
def test_only_canonical_closed_unreferenced_keys_can_be_deleted(key: str) -> None:
    assert not eligible(key, WINDOW, BytesIO(MARKS))


@pytest.mark.parametrize(
    "key",
    [
        index_path(replace(INDEX, epoch=0)),
        page_path(replace(FIRST, epoch=0), 0),
        index_path(replace(INDEX, epoch=1)),
        index_path(replace(INDEX, digest="4" * 64)),
        page_path(replace(FIRST, epoch=2), 0),
        page_path(replace(FIRST, digest="4" * 64), 0),
        page_path(FIRST, 1),
        page_path(LAST, 2),
    ],
)
def test_legacy_and_unused_parts_can_be_collected(key: str) -> None:
    assert eligible(key, WINDOW, BytesIO(MARKS))


@pytest.mark.parametrize(
    "payload",
    [
        MARKS[:-1],
        encode_reference(FIRST) + bytes(8) + bytes(32),
        encode_reference(FIRST) + encode_reference(replace(LAST, epoch=3)),
    ],
)
def test_damaged_or_future_reference_is_rejected(payload: bytes) -> None:
    with pytest.raises(InvalidArchiveCut):
        page_reference(BytesIO(payload), INDEX, 1)


def test_new_index_may_only_inherit_the_exact_protected_reference() -> None:
    active = replace(INDEX, epoch=3)
    current = encode_reference(FIRST) + encode_reference(replace(LAST, epoch=3))
    validate_references(active, BytesIO(current), WINDOW, BytesIO(MARKS))

    with pytest.raises(InvalidArchiveCut, match="Unprotected"):
        validate_references(
            active, BytesIO(encode_reference(LAST) * 2), WINDOW, BytesIO(MARKS)
        )

    with pytest.raises(InvalidArchiveCut, match="Unprotected"):
        validate_references(
            replace(active, file_count=513),
            BytesIO(current + encode_reference(FIRST)),
            WINDOW,
            BytesIO(MARKS),
        )


@pytest.mark.parametrize(
    "url",
    [
        ROOT.replace(ORIGIN.scope, "b" * 64),
        ROOT.replace("ready.json", "latest.json"),
        ROOT.replace(PREFIX, "../" + PREFIX),
        ROOT + "?versionId=test",
        "/receipts/" + PREFIX + "ready.json",
    ],
)
async def test_unknown_metadata_namespace_is_rejected(url: str) -> None:
    async with AsyncClient() as client:
        with pytest.raises(InvalidArchiveCut, match="location"):
            ArchiveObjects.from_manifest(client, url, ORIGIN.scope)


@pytest.mark.parametrize(
    "fault", ["wrong-prefix", "foreign-key", "missing-etag", "truncated", "invalid-xml"]
)
async def test_incomplete_listing_never_returns_a_partial_delete_batch(
    fault: str,
) -> None:
    async def serve(request: Request) -> Response:
        assert request.method == "GET"
        assert request.url.params["prefix"] == PREFIX

        key = PREFIX + "page/" + FIRST.digest
        row = f'<Contents><Key>{key}</Key><ETag>"object"</ETag></Contents>'
        second = row.replace(FIRST.digest, LAST.digest)
        prefix = PREFIX
        if fault == "wrong-prefix":
            prefix = "other/"
        elif fault == "foreign-key":
            second = second.replace(PREFIX, "other/")
        elif fault == "missing-etag":
            second = second.replace('"object"', "weak")
        elif fault == "truncated":
            second = ""

        listing = (
            f"<ListBucketResult><Prefix>{prefix}</Prefix><KeyCount>2</KeyCount>"
            f"<IsTruncated>false</IsTruncated>{row}{second}</ListBucketResult>"
        )
        if fault == "invalid-xml":
            listing = listing[:-2]

        return Response(200, content=listing.encode())

    async with AsyncClient(transport=MockTransport(serve)) as client:
        objects = ArchiveObjects.from_manifest(client, ROOT, ORIGIN.scope)
        with pytest.raises(InvalidArchiveCut):
            async for _ in objects.candidates(WINDOW, BytesIO(MARKS), 2):
                pytest.fail("A partial page cannot authorize any deletion")


async def test_shared_page_still_has_to_match_both_record_counts() -> None:
    key = f"{archive_prefix(ORIGIN.generation)}2026-12-27/00001-domain_events-1.ndjson"
    entry = ArchiveFile(key=key, digest="f" * 64, version_id="first")
    payload = json.encode([entry, replace(entry, key=key.replace("00001-", "00002-"))])
    ref = PageReference(epoch=1, digest=sha256(payload).hexdigest())
    record = encode_reference(ref)
    active = replace(INDEX, file_count=2, epoch=3)
    protected = replace(INDEX, file_count=1)
    requests = []

    async def serve(request: Request) -> Response:
        requests.append(request.url)
        return Response(200, content=payload)

    async with AsyncClient(transport=MockTransport(serve)) as client:
        pages = ArchivePages(
            client=client, directory=ROOT.rpartition("/")[0], origin=ORIGIN
        )
        files = pages.indexed_files(
            active, BytesIO(record), check_also=(protected, BytesIO(record))
        )
        with pytest.raises(InvalidArchiveCut, match="Incomplete"):
            _ = [item async for item in files]

    assert len(requests) == 1
