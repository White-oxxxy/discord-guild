import re
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from hashlib import sha256

from httpx2 import Response

from tests.factories.archive_cut.history.model import SnapshotRef
from tests.factories.archive_cut.listing import next_cursor
from tests.factories.archive_cut.manifest import (
    InvalidArchiveCut,
    ReadyCut,
    require_version,
)
from tests.factories.archive_cut.objects import ArchiveObjects, document, part_epoch
from tests.factories.archive_cut.storage import ChangefeedCuts

ROOT = "ready.json"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class MetadataVersion:
    path: str
    version_id: str
    etag: str


class HistoryHeadChanged(InvalidArchiveCut):
    pass


def reference(ready: ReadyCut, response: Response) -> SnapshotRef:
    version = require_version(response.headers.get("x-amz-version-id"))
    try:
        written = parsedate_to_datetime(response.headers["last-modified"])
    except (KeyError, ValueError, TypeError) as error:
        raise InvalidArchiveCut("Invalid changefeed version time") from error

    if written.utcoffset() != timedelta():
        raise InvalidArchiveCut("Expected UTC changefeed version time")

    history = ready.cleanup.history if ready.cleanup else None
    if history is not None and (
        (history.before is not None and history.before > written)
        or any(point.written_at > written for point in history.protected)
        or any(pin.target.written_at > written for pin in history.pins)
    ):
        raise InvalidArchiveCut("Future changefeed history reference")

    return SnapshotRef(
        version_id=version,
        digest=sha256(response.content).hexdigest(),
        cut=ready.cut,
        written_at=written,
    )


async def read_root(
    cuts: ChangefeedCuts, version_id: str | None = None
) -> tuple[ReadyCut, Response]:
    ready, response = await cuts.read_manifest(version_id=version_id)
    if ready is None or ready.index is None or ready.marker_version is None:
        raise InvalidArchiveCut("Missing versioned changefeed snapshot")

    return ready, response


async def metadata_versions(
    objects: ArchiveObjects, *, page_size: int, roots_only: bool = False
) -> AsyncIterator[MetadataVersion]:
    if not 1 <= page_size <= 1000:
        raise InvalidArchiveCut("Invalid changefeed versions page size")

    prefix = objects.prefix + ROOT if roots_only else objects.prefix
    params = {"versions": "", "prefix": prefix, "max-keys": str(page_size)}
    cursor = ("", "")
    previous = ""
    last_version = ""
    while True:
        response = await objects.client.get(objects.bucket, params=params)
        page = document(response, "ListVersionsResult")
        if page.findtext("{*}Prefix") != prefix:
            raise InvalidArchiveCut("Unexpected changefeed version prefix")

        for removed in page.findall("{*}DeleteMarker"):
            key = removed.findtext("{*}Key") or ""
            path = key.removeprefix(objects.prefix)
            if (
                not key.startswith(prefix)
                or path == ROOT
                or part_epoch(path) is not None
            ):
                raise InvalidArchiveCut("Deleted changefeed metadata in history")

        items = page.findall("{*}Version")
        if len(items) > page_size:
            raise InvalidArchiveCut("Oversized changefeed version listing")

        for item in items:
            key = item.findtext("{*}Key")
            if not key or not key.startswith(prefix) or key < previous:
                raise InvalidArchiveCut("Unordered changefeed versions")

            path = key.removeprefix(objects.prefix)
            if path != ROOT and part_epoch(path) is None:
                continue

            version_id = require_version(item.findtext("{*}VersionId"))
            if key == previous and (path != ROOT or last_version == version_id):
                raise InvalidArchiveCut("Duplicate changefeed metadata version")

            etag = item.findtext("{*}ETag")
            if not etag or not re.fullmatch(r'"[!#-~]+"', etag):
                raise InvalidArchiveCut("Missing changefeed version ETag")

            previous = key
            last_version = version_id
            yield MetadataVersion(path=path, version_id=version_id, etag=etag)

        following = next_cursor(page, previous, cursor)
        if following is None:
            return

        cursor = following
        params["key-marker"], params["version-id-marker"] = cursor


async def retention_floor(
    cuts: ChangefeedCuts,
    version: str,
    threshold: datetime,
    page_size: int,
) -> datetime | None:
    first = True
    async for item in metadata_versions(
        cuts.metadata(), page_size=page_size, roots_only=True
    ):
        if first and item.version_id != version:
            raise HistoryHeadChanged(
                "Changefeed head changed during retention planning"
            )

        first = False
        ready, response = await read_root(cuts, item.version_id)
        point = reference(ready, response)
        if point.written_at <= threshold:
            return point.written_at

    if first:
        raise InvalidArchiveCut("Missing changefeed version listing")

    return None
