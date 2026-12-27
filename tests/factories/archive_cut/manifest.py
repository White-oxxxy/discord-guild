import re
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from uuid import UUID

from httpx2 import AsyncClient
from msgspec import DecodeError, json

from tests.factories.archive_cut.history.model import (
    MAX_PINS,
    HistoryRetention,
    SnapshotRef,
)
from tests.factories.changefeed import TABLES
from tests.factories.inventory_checkpoint import InvalidCheckpoint, valid_cut

LEGACY_MAX_FILES = 1000
PAGE_SIZE = 256
MAX_EPOCH = 2**64 - 1


class InvalidArchiveCut(InvalidCheckpoint):
    pass


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ArchiveOrigin:
    cluster_id: UUID
    database_id: int
    job_id: int
    generation: UUID
    bucket: str
    scope: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ArchiveFile:
    key: str
    digest: str
    version_id: str | None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class PageIndex:
    digest: str
    file_count: int
    epoch: int = 0


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ArchiveWindow:
    open_epoch: int
    protected: PageIndex
    delete_after: datetime | None = None
    history: HistoryRetention | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReadyCut:
    format_version: int
    origin: ArchiveOrigin
    cut: Decimal
    marker: str
    resolved: Decimal
    files: dict[str, str] | None = None
    index: PageIndex | None = None
    cleanup: ArchiveWindow | None = None
    marker_version: str | None = None


def encode_manifest(ready: ReadyCut) -> bytes:
    if ready.format_version == 4:
        return json.encode(ready)

    record = asdict(ready)
    if ready.marker_version is None:
        del record["marker_version"]

    if ready.cleanup is None:
        del record["cleanup"]
    else:
        del record["cleanup"]["history"]

    if ready.format_version == 2 and ready.index is not None:
        del record["index"]["epoch"]

    return json.encode(record)


def archive_prefix(generation: UUID) -> str:
    return f"history/{generation}/"


def validate_key(key: str, generation: UUID, suffix: str) -> None:
    prefix = archive_prefix(generation)
    if len(key) > 1024 or not key.startswith(prefix) or not key.endswith(suffix):
        raise InvalidArchiveCut("Unexpected changefeed key")

    name = key.removeprefix(prefix).removesuffix(suffix)
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}/[A-Za-z0-9_-]+", name):
        raise InvalidArchiveCut("Invalid changefeed key")


def validate_file_key(key: str, generation: UUID) -> None:
    validate_key(key, generation, ".ndjson")
    if not any(f"-{table.name}-" in key for table in TABLES):
        raise InvalidArchiveCut("Unexpected changefeed table")


def validate_digest(digest: str) -> None:
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise InvalidArchiveCut("Invalid changefeed checksum")


def validate_version(version_id: str | None) -> None:
    if version_id is not None and (
        not version_id.strip() or version_id == "null" or len(version_id) > 1024
    ):
        raise InvalidArchiveCut("Invalid changefeed version")


def require_version(value: str | None) -> str:
    if value is None:
        raise InvalidArchiveCut("Missing immutable changefeed version")

    validate_version(value)
    return value


def validate_header(ready: ReadyCut, origin: ArchiveOrigin) -> None:
    if ready.format_version not in (1, 2, 3, 4) or ready.origin != origin:
        raise InvalidArchiveCut("Unexpected changefeed origin or format")

    if not valid_cut(ready.cut) or not valid_cut(ready.resolved):
        raise InvalidArchiveCut("Invalid changefeed timestamp")

    if ready.resolved <= ready.cut:
        raise InvalidArchiveCut("Changefeed has not passed the requested cut")

    validate_key(ready.marker, origin.generation, ".RESOLVED")
    validate_version(ready.marker_version)


def validate_index(index: PageIndex) -> None:
    if type(index.file_count) is not int or not 1 <= index.file_count < 2**63:
        raise InvalidArchiveCut("Invalid changefeed page count")

    if type(index.epoch) is not int or not 0 <= index.epoch <= MAX_EPOCH:
        raise InvalidArchiveCut("Invalid changefeed index epoch")

    validate_digest(index.digest)


def validate_window(index: PageIndex, window: ArchiveWindow) -> None:
    protected = window.protected
    validate_index(protected)

    if (
        type(window.open_epoch) is not int
        or not 1 <= protected.epoch < window.open_epoch <= MAX_EPOCH
        or index.file_count < protected.file_count
        or (index != protected and index.epoch != window.open_epoch)
    ):
        raise InvalidArchiveCut("Invalid changefeed cleanup window")

    if (
        window.delete_after is not None
        and window.delete_after.utcoffset() != timedelta()
    ):
        raise InvalidArchiveCut("Invalid changefeed cleanup time")


def validate_snapshot(ref: SnapshotRef, cut: Decimal) -> None:
    if (
        not valid_cut(ref.cut)
        or ref.cut > cut
        or ref.written_at.utcoffset() != timedelta()
    ):
        raise InvalidArchiveCut("Invalid historical changefeed snapshot")

    require_version(ref.version_id)
    validate_digest(ref.digest)


def validate_history(ready: ReadyCut, history: HistoryRetention | None) -> None:
    if ready.format_version != 4:
        if history is not None:
            raise InvalidArchiveCut("Unexpected changefeed history")
        return

    if (
        history is None
        or ready.marker_version is None
        or history.lifetime <= timedelta()
        or history.revision.version != 7
        or (history.before is not None and history.before.utcoffset() != timedelta())
        or len(history.pins) > MAX_PINS
        or len(history.protected) > MAX_PINS
    ):
        raise InvalidArchiveCut("Invalid changefeed history policy")

    holds = {ref.version_id: ref for ref in history.protected}
    if len(holds) != len(history.protected):
        raise InvalidArchiveCut("Duplicate protected changefeed version")

    for ref in history.protected:
        validate_snapshot(ref, ready.cut)

    if len({pin.id for pin in history.pins}) != len(history.pins):
        raise InvalidArchiveCut("Duplicate changefeed pin")

    identities = holds.copy()
    for pin in history.pins:
        validate_snapshot(pin.target, ready.cut)
        if identities.setdefault(pin.target.version_id, pin.target) != pin.target:
            raise InvalidArchiveCut("Conflicting pinned changefeed versions")

        if pin.id.version != 7 or (
            pin.expires_at is not None and pin.expires_at.utcoffset() != timedelta()
        ):
            raise InvalidArchiveCut("Invalid changefeed pin")

        if (
            history.before is not None
            and pin.target.written_at < history.before
            and holds.get(pin.target.version_id) != pin.target
        ):
            raise InvalidArchiveCut("Unprotected historical changefeed pin")


def validate_manifest(ready: ReadyCut, origin: ArchiveOrigin) -> None:
    validate_header(ready, origin)

    if ready.format_version < 3 and ready.cleanup is not None:
        raise InvalidArchiveCut("Unexpected changefeed cleanup window")

    if ready.format_version >= 2:
        if ready.files is not None or ready.index is None:
            raise InvalidArchiveCut("Invalid changefeed page index")

        validate_index(ready.index)
        if ready.format_version >= 3:
            if ready.cleanup is None:
                raise InvalidArchiveCut("Missing changefeed cleanup window")

            validate_window(ready.index, ready.cleanup)
            validate_history(ready, ready.cleanup.history)
        elif ready.index.epoch != 0:
            raise InvalidArchiveCut("Unexpected changefeed index epoch")

        return

    if (
        ready.index is not None
        or not ready.files
        or len(ready.files) > LEGACY_MAX_FILES
    ):
        raise InvalidArchiveCut("Invalid legacy changefeed manifest")

    for key, digest in ready.files.items():
        validate_file_key(key, origin.generation)
        validate_digest(digest)


async def resolved_marker(
    client: AsyncClient, marker: str, *, version_id: str | None = None
) -> tuple[Decimal, str | None]:
    params = {"versionId": version_id} if version_id is not None else None
    response = await client.get(marker, params=params)
    if response.status_code == 404:
        raise InvalidArchiveCut("Missing resolved marker")

    response.raise_for_status()
    version = response.headers.get("x-amz-version-id")
    if version == "null":
        version = None
    validate_version(version)
    if version_id is not None and version_id != version:
        raise InvalidArchiveCut("Changed resolved marker version")

    try:
        record = json.decode(response.content, type=dict[str, str])
    except DecodeError as error:
        raise InvalidArchiveCut("Invalid resolved marker") from error

    value = record.get("resolved", "")
    if not re.fullmatch(r"[0-9]{1,19}(?:\.[0-9]{1,10})?", value):
        raise InvalidArchiveCut("Invalid resolved timestamp")

    return Decimal(value), version


async def resolved_timestamp(client: AsyncClient, marker: str) -> Decimal:
    value, _ = await resolved_marker(client, marker)
    return value
