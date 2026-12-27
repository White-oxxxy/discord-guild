from collections.abc import AsyncIterator
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from uuid import UUID

import pytest
from httpx2 import AsyncClient, MockTransport, Request, Response
from msgspec import json

from tests.factories.archive_cut import pages
from tests.factories.archive_cut.listing import ObjectVersion, archive_objects
from tests.factories.archive_cut.manifest import (
    PAGE_SIZE,
    ArchiveFile,
    ArchiveOrigin,
    InvalidArchiveCut,
    PageIndex,
    ReadyCut,
    archive_prefix,
    resolved_timestamp,
    validate_manifest,
)
from tests.factories.archive_cut.pages import ArchivePages
from tests.factories.archive_cut.verification import verified_digest

ORIGIN = ArchiveOrigin(
    cluster_id=UUID(int=1),
    database_id=100,
    job_id=455,
    generation=UUID(int=2),
    bucket="/feed/",
    scope="a" * 64,
)
PREFIX = f"{archive_prefix(ORIGIN.generation)}2026-12-27/"
FILE = f"{PREFIX}00001-domain_events-1.ndjson"
READY = ReadyCut(
    format_version=1,
    origin=ORIGIN,
    cut=Decimal("1798393511767991299.0000000001"),
    marker=f"{PREFIX}00002.RESOLVED",
    resolved=Decimal("1798393511767991299.0000000002"),
    files={FILE: "b" * 64},
)


def test_archive_cut_round_trip_preserves_the_logical_clock() -> None:
    decoded = json.decode(json.encode(READY), type=ReadyCut)
    validate_manifest(decoded, ORIGIN)

    assert decoded == READY
    assert decoded.cut < decoded.resolved


@pytest.mark.parametrize(
    "origin",
    [
        replace(ORIGIN, cluster_id=UUID(int=3)),
        replace(ORIGIN, database_id=101),
        replace(ORIGIN, job_id=456),
        replace(ORIGIN, generation=UUID(int=4)),
        replace(ORIGIN, bucket="/another/"),
        replace(ORIGIN, scope="b" * 64),
    ],
)
def test_foreign_origin_cannot_authorize_a_cut(origin: ArchiveOrigin) -> None:
    with pytest.raises(InvalidArchiveCut, match="origin"):
        validate_manifest(READY, origin)


@pytest.mark.parametrize(
    "ready",
    [
        replace(READY, format_version=2),
        replace(READY, cut=Decimal("NaN")),
        replace(READY, cut=Decimal("1.12345678901")),
        replace(READY, resolved=READY.cut),
        replace(READY, resolved=Decimal(1)),
        replace(READY, resolved=Decimal("Infinity")),
        replace(READY, marker="elsewhere.RESOLVED"),
        replace(READY, marker=f"{PREFIX}../00002.RESOLVED"),
        replace(READY, files={}),
        replace(READY, files={FILE: "invalid"}),
        replace(READY, files={f"https://other/{FILE}": "b" * 64}),
        replace(READY, files={f"{PREFIX}00001-inbox-1.ndjson": "b" * 64}),
        replace(READY, files={f"{PREFIX}%2f-domain_events-1.ndjson": "b" * 64}),
        replace(
            READY,
            files={
                f"{PREFIX}{i}-domain_events-1.ndjson": "a" * 64 for i in range(1001)
            },
        ),
    ],
    ids=[
        "version",
        "nan",
        "precision",
        "equal",
        "behind",
        "infinity",
        "foreign-marker",
        "traversal",
        "empty",
        "checksum",
        "absolute-url",
        "unexpected-table",
        "encoded-slash",
        "oversized",
    ],
)
def test_invalid_manifest_is_rejected_before_fetching_files(ready: ReadyCut) -> None:
    with pytest.raises(InvalidArchiveCut):
        validate_manifest(ready, ORIGIN)


@pytest.mark.parametrize(
    "body",
    [
        b"invalid",
        b"{}",
        b'{"resolved": 123.0000000001}',
        b'{"resolved": "123.00000000001"}',
        b'{"resolved": "Infinity"}',
    ],
)
async def test_invalid_marker_cannot_round_a_timestamp_up(body: bytes) -> None:
    async def serve(request: Request) -> Response:
        return Response(200, content=body)

    async with AsyncClient(
        base_url="https://storage.test/feed/",
        transport=MockTransport(serve),
    ) as client:
        with pytest.raises(InvalidArchiveCut):
            await resolved_timestamp(client, READY.marker)


@pytest.mark.parametrize(
    "index",
    [
        None,
        PageIndex(digest="a" * 64, file_count=0),
        PageIndex(digest="bad", file_count=10),
    ],
)
def test_paged_manifest_requires_a_valid_index(index: PageIndex | None) -> None:
    ready = replace(READY, format_version=2, files=None, index=index)
    with pytest.raises(InvalidArchiveCut):
        validate_manifest(ready, ORIGIN)


async def test_full_verification_detects_corruption_even_with_same_version() -> None:
    item = ObjectVersion(key=FILE, version_id="pinned")
    pinned = ArchiveFile(key=FILE, digest="a" * 64, version_id="pinned")
    reads = []

    async def serve(request: Request) -> Response:
        reads.append(request.url)
        return Response(200, content=b"changed", headers={"x-amz-version-id": "pinned"})

    async with AsyncClient(
        base_url="https://storage.test/feed/",
        transport=MockTransport(serve),
    ) as client:
        assert await verified_digest(client, item, pinned, audit=False) == pinned.digest
        assert not reads

        with pytest.raises(InvalidArchiveCut, match="Changed"):
            await verified_digest(client, item, pinned, audit=True)

        assert len(reads) == 1


@pytest.mark.parametrize("version", [None, "null"])
async def test_null_versions_require_rechecking_the_content(
    version: str | None,
) -> None:
    marker = f"<VersionId>{version}</VersionId>" if version else ""
    payload = f"""<ListVersionsResult><IsTruncated>false</IsTruncated>
        <Version><Key>{FILE}</Key>{marker}<IsLatest>true</IsLatest></Version>
        </ListVersionsResult>"""

    async def serve(request: Request) -> Response:
        if "versions" in request.url.params:
            return Response(200, content=payload.encode())

        return Response(200, content=b"changed")

    async with AsyncClient(
        base_url="https://storage.test/feed/",
        transport=MockTransport(serve),
    ) as client:
        (item,) = [row async for row in archive_objects(client, ORIGIN.generation)]
        assert item.version_id is None

        prior = ArchiveFile(key=FILE, digest="a" * 64, version_id=None)
        with pytest.raises(InvalidArchiveCut, match="Changed"):
            await verified_digest(client, item, prior, audit=False)


async def test_rolled_index_is_read_in_order_and_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pages, "CHUNK", 32)
    objects: dict[str, bytes] = {}

    async def serve(request: Request) -> Response:
        if request.method == "PUT":
            assert request.headers["if-none-match"] == "*"
            objects[request.url.path] = await request.aread()
            return Response(200)

        return Response(200, content=objects[request.url.path])

    async def entries() -> AsyncIterator[ArchiveFile]:
        for number in range(PAGE_SIZE * 2 + 1):
            yield ArchiveFile(
                key=f"{PREFIX}{number:06d}-domain_events-1.ndjson",
                digest="b" * 64,
                version_id=str(number),
            )

    async with AsyncClient(transport=MockTransport(serve)) as client:
        store = ArchivePages(
            client=client, directory="https://store.test", origin=ORIGIN
        )
        async with store.open_index(None) as previous:
            index = await store.write(entries(), None, previous)

        ready = replace(READY, format_version=2, files=None, index=index)
        async with store.open_index(ready.index) as source:
            count = 0
            async for stored in store.files(ready, source):
                assert stored.version_id == str(count)
                count += 1

        assert count == index.file_count == PAGE_SIZE * 2 + 1
        assert source.closed
        assert len(objects) == 4


@pytest.mark.parametrize("damage", ["duplicate", "wrong_generation", "short"])
async def test_valid_hash_is_not_enough_for_invalid_page_contents(damage: str) -> None:
    first = ArchiveFile(key=FILE, digest="a" * 64, version_id="v1")
    entries = [first]
    if damage == "duplicate":
        entries.append(first)
    elif damage == "wrong_generation":
        entries.append(
            replace(first, key=FILE.replace(str(ORIGIN.generation), str(UUID(int=4))))
        )

    body = json.encode(entries)
    index_bytes = sha256(body).digest()
    index = PageIndex(digest=sha256(index_bytes).hexdigest(), file_count=2)
    ready = replace(READY, format_version=2, files=None, index=index)

    async def serve(request: Request) -> Response:
        return Response(
            200, content=index_bytes if "/index/" in request.url.path else body
        )

    async with AsyncClient(transport=MockTransport(serve)) as client:
        store = ArchivePages(
            client=client, directory="https://store.test", origin=ORIGIN
        )
        async with store.open_index(ready.index) as source:
            with pytest.raises(InvalidArchiveCut):
                _ = [entry async for entry in store.files(ready, source)]

        assert source.closed
