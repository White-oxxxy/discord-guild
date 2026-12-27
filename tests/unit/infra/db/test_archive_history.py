from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from email.utils import format_datetime
from sqlite3 import ProgrammingError
from uuid import UUID, uuid7

import pytest
from httpx2 import AsyncClient, MockTransport, Request, Response
from msgspec import json

from tests.factories.archive_cut.history.model import (
    MAX_PINS,
    HistoryRetention,
    SnapshotPin,
    SnapshotRef,
)
from tests.factories.archive_cut.history.pins import check_deadline
from tests.factories.archive_cut.history.plan import PageBounds, VersionPlan
from tests.factories.archive_cut.history.reader import available
from tests.factories.archive_cut.history.versions import (
    ROOT,
    MetadataVersion,
    metadata_versions,
    reference,
)
from tests.factories.archive_cut.manifest import (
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
from tests.factories.archive_cut.objects import ArchiveObjects

NOW = datetime(2026, 12, 27, tzinfo=UTC)
DAY = timedelta(days=1)
ORIGIN = ArchiveOrigin(
    cluster_id=UUID(int=1),
    database_id=11,
    generation=UUID(int=2),
    job_id=12,
    bucket="/feed/",
    scope="a" * 64,
)
PREFIX = f"{ORIGIN.scope}/"
URL = f"https://storage.test/receipts/{PREFIX}{ROOT}"
INDEX = PageIndex(digest="0" * 64, file_count=1, epoch=1)
POINT = SnapshotRef(
    version_id="first", digest="1" * 64, cut=Decimal(2), written_at=NOW - 9 * DAY
)
PIN = SnapshotPin(id=uuid7(), target=POINT, expires_at=NOW + DAY)
HISTORY = HistoryRetention(
    revision=uuid7(),
    lifetime=7 * DAY,
    before=NOW - 7 * DAY,
    protected=(POINT,),
    pins=(PIN,),
)
WINDOW = ArchiveWindow(open_epoch=2, protected=INDEX, history=HISTORY)
READY = ReadyCut(
    format_version=4,
    origin=ORIGIN,
    cut=Decimal(3),
    resolved=Decimal(4),
    marker=f"{archive_prefix(ORIGIN.generation)}2026-12-27/00003.RESOLVED",
    marker_version="original",
    index=INDEX,
    cleanup=WINDOW,
)


def test_versioned_manifest_round_trip_preserves_utc_and_pin_identities() -> None:
    encoded = encode_manifest(READY)
    ready = json.decode(encoded, type=ReadyCut)
    validate_manifest(ready, ORIGIN)
    assert ready == READY
    assert encode_manifest(ready) == encoded

    legacy = replace(READY, format_version=3, cleanup=replace(WINDOW, history=None))
    assert b'"history"' not in encode_manifest(legacy)
    assert json.decode(encode_manifest(legacy), type=ReadyCut) == legacy


@pytest.mark.parametrize(
    "history",
    [
        None,
        replace(HISTORY, revision=UUID(int=1)),
        replace(HISTORY, lifetime=timedelta()),
        replace(HISTORY, lifetime=-DAY),
        replace(HISTORY, before=NOW.replace(tzinfo=None)),
        replace(HISTORY, protected=()),
        replace(HISTORY, protected=(POINT, POINT)),
        replace(HISTORY, pins=(PIN, PIN)),
        replace(HISTORY, pins=(replace(PIN, id=UUID(int=1)),)),
        replace(HISTORY, pins=(replace(PIN, expires_at=NOW.replace(tzinfo=None)),)),
        replace(
            HISTORY, pins=tuple(replace(PIN, id=uuid7()) for _ in range(MAX_PINS + 1))
        ),
        replace(
            HISTORY,
            before=None,
            pins=(replace(PIN, target=replace(POINT, cut=Decimal(1))),),
        ),
    ],
)
def test_invalid_retention_cannot_authorize_cleanup(
    history: HistoryRetention | None,
) -> None:
    with pytest.raises(InvalidArchiveCut):
        validate_manifest(
            replace(READY, cleanup=replace(WINDOW, history=history)), ORIGIN
        )


@pytest.mark.parametrize(
    "point",
    [
        replace(POINT, version_id="null"),
        replace(POINT, version_id=""),
        replace(POINT, written_at=NOW.replace(tzinfo=None)),
        replace(POINT, digest="missing"),
        replace(POINT, cut=Decimal(4)),
        replace(POINT, cut=Decimal("NaN")),
    ],
)
def test_reject_invalid_held_identity(point: SnapshotRef) -> None:
    history = replace(HISTORY, pins=(), protected=(point,))
    with pytest.raises(InvalidArchiveCut):
        validate_manifest(
            replace(READY, cleanup=replace(WINDOW, history=history)), ORIGIN
        )


@pytest.mark.parametrize(
    "root",
    [
        replace(READY, format_version=3),
        replace(READY, marker_version=None),
        replace(READY, marker_version="null"),
    ],
)
def test_history_requires_versioned_root_and_marker(root: ReadyCut) -> None:
    with pytest.raises(InvalidArchiveCut):
        validate_manifest(root, ORIGIN)


@pytest.mark.parametrize(
    ("version", "written"),
    [
        ("", format_datetime(NOW)),
        ("null", format_datetime(NOW)),
        ("valid", "bad-date"),
        ("valid", format_datetime(NOW - 8 * DAY)),
    ],
)
def test_root_identity_rejects_missing_versions_and_impossible_dates(
    version: str, written: str
) -> None:
    response = Response(
        200, headers={"x-amz-version-id": version, "last-modified": written}
    )
    with pytest.raises(InvalidArchiveCut):
        reference(READY, response)


def test_holds_expire_at_deadline_without_reopening_sibling_versions() -> None:
    assert available(HISTORY, POINT, NOW)
    assert not available(HISTORY, POINT, NOW + DAY)
    assert not available(HISTORY, replace(POINT, version_id="other"), NOW)

    boundary = replace(POINT, written_at=NOW - 7 * DAY)
    assert available(HISTORY, boundary, NOW + DAY)
    assert available(HISTORY, replace(boundary, version_id="tied"), NOW + DAY)

    for deadline in (NOW, NOW - DAY, NOW.replace(tzinfo=None)):
        with pytest.raises(InvalidArchiveCut):
            check_deadline(deadline, NOW)


def test_version_plan_validates_files_and_expires_roots_before_unreachable_parts() -> (
    None
):
    part = MetadataVersion(path="page/a", version_id="a", etag='"a"')
    shared = replace(part, path="page/b", version_id="b")
    root = replace(part, path=ROOT, version_id="c")
    expired = replace(root, version_id="d")
    entry = ArchiveFile(key="file", version_id="original", digest="a" * 64)

    with VersionPlan.open() as plan:
        plan.stage(part)
        plan.stage(shared)
        plan.stage(root, expire=False)
        plan.stage(expired)
        plan.mark(shared.path, PageBounds(count=1, first="file", last="file"))
        assert list(plan.roots()) == [root, expired]
        assert list(plan.expired()) == [expired, part]

        plan.record_files((entry,))
        plan.verify_files((entry,))
        with pytest.raises(InvalidArchiveCut, match="Duplicate"):
            plan.stage(root)
        with pytest.raises(InvalidArchiveCut, match="differs"):
            plan.verify_files((replace(entry, version_id="replacement"),))

    with pytest.raises(ProgrammingError, match="closed"):
        plan.bounds(part.path)


@pytest.mark.parametrize(
    ("kind", "version", "etag"),
    [
        ("DeleteMarker", "deleted", '"e"'),
        ("Version", "null", '"e"'),
        ("Version", "ok", "*"),
        ("Version", "ok", ""),
    ],
)
async def test_invalid_metadata_version_listing_is_never_actionable(
    kind: str, version: str, etag: str
) -> None:
    async def serve(request: Request) -> Response:
        assert request.url.params["prefix"] == PREFIX
        payload = (
            f"<ListVersionsResult><Prefix>{PREFIX}</Prefix>"
            f"<{kind}><Key>{PREFIX}{ROOT}</Key><VersionId>{version}</VersionId>"
            f"<ETag>{etag}</ETag></{kind}>"
            "<IsTruncated>false</IsTruncated></ListVersionsResult>"
        )
        return Response(200, content=payload.encode())

    async with AsyncClient(transport=MockTransport(serve)) as client:
        objects = ArchiveObjects.from_manifest(client, URL, ORIGIN.scope)
        with pytest.raises(InvalidArchiveCut):
            async for _ in metadata_versions(objects, page_size=1):
                pytest.fail("An invalid version cannot be scheduled for deletion")
