from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from hashlib import sha256

from httpx2 import Response

from tests.factories.archive_cut.history.model import (
    HistoryRetention,
    SnapshotPin,
    SnapshotRef,
)
from tests.factories.archive_cut.history.versions import (
    metadata_versions,
    read_root,
    reference,
)
from tests.factories.archive_cut.manifest import (
    ArchiveFile,
    InvalidArchiveCut,
    ReadyCut,
    require_version,
    resolved_marker,
    validate_snapshot,
)
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.inventory_checkpoint import valid_cut
from tests.factories.inventory_cleanup import server_time


def retention_of(ready: ReadyCut) -> HistoryRetention:
    if ready.cleanup is None or ready.cleanup.history is None:
        raise InvalidArchiveCut("Changefeed history retention is not active")

    return ready.cleanup.history


def live_pins(history: HistoryRetention, now: datetime) -> tuple[SnapshotPin, ...]:
    return tuple(
        pin for pin in history.pins if pin.expires_at is None or pin.expires_at > now
    )


def available(history: HistoryRetention, ref: SnapshotRef, now: datetime) -> bool:
    if history.before is None or ref.written_at >= history.before:
        return True

    return any(pin.target == ref for pin in live_pins(history, now))


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ArchiveHistory:
    cuts: ChangefeedCuts
    page_size: int = 100

    async def current(self) -> tuple[ReadyCut, Response]:
        await self.cuts.require_versioning()
        ready, response = await read_root(self.cuts)
        retention_of(ready)
        return ready, response

    async def latest(self) -> SnapshotRef:
        ready, response = await self.current()
        return reference(ready, response)

    async def at_or_before(self, cut: Decimal) -> SnapshotRef | None:
        if not valid_cut(cut):
            raise InvalidArchiveCut("Invalid historical changefeed cut")

        ready, response = await self.current()
        history = retention_of(ready)
        now = server_time(response)
        head = reference(ready, response)
        if head.cut <= cut:
            return head

        async for item in metadata_versions(
            self.cuts.metadata(), page_size=self.page_size, roots_only=True
        ):
            historical, reply = await read_root(self.cuts, item.version_id)
            if historical.cut > cut:
                continue

            point = reference(historical, reply)
            if available(history, point, now):
                return point

        return None

    async def open(self, ref: SnapshotRef) -> ReadyCut:
        current, response = await self.current()
        validate_snapshot(ref, current.cut)
        if not available(retention_of(current), ref, server_time(response)):
            raise InvalidArchiveCut("Expired changefeed snapshot")

        ready, reply = await read_root(self.cuts, ref.version_id)
        if reference(ready, reply) != ref:
            raise InvalidArchiveCut("Historical changefeed identity mismatch")

        resolved, _ = await resolved_marker(
            self.cuts.feed, ready.marker, version_id=ready.marker_version
        )
        if resolved != ready.resolved:
            raise InvalidArchiveCut("Historical resolved marker mismatch")

        return ready

    async def entries(self, ref: SnapshotRef) -> AsyncIterator[ArchiveFile]:
        ready = await self.open(ref)
        async for entry in self.cuts.entries(ready):
            require_version(entry.version_id)
            yield entry

    async def check_versions(self, ref: SnapshotRef) -> None:
        async for entry in self.entries(ref):
            version = require_version(entry.version_id)
            reply = await self.cuts.feed.head(entry.key, params={"versionId": version})
            if reply.status_code == 404:
                raise InvalidArchiveCut("Missing historical changefeed file")

            reply.raise_for_status()
            if reply.headers.get("x-amz-version-id") != version:
                raise InvalidArchiveCut("Unexpected historical changefeed version")

    async def files(self, ref: SnapshotRef) -> AsyncIterator[tuple[str, bytes]]:
        async for entry in self.entries(ref):
            version = require_version(entry.version_id)
            response = await self.cuts.feed.get(
                entry.key, params={"versionId": version}
            )
            if response.status_code == 404:
                raise InvalidArchiveCut("Missing historical changefeed file")

            response.raise_for_status()
            if (
                response.headers.get("x-amz-version-id") != version
                or sha256(response.content).hexdigest() != entry.digest
            ):
                raise InvalidArchiveCut("Damaged historical changefeed file")

            yield entry.key, response.content
