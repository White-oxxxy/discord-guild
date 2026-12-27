from collections.abc import AsyncGenerator
from contextlib import aclosing
from dataclasses import dataclass

from httpx2 import Response

from tests.factories.archive_cut.history.model import HistoryRetention, SnapshotRef
from tests.factories.archive_cut.history.plan import PageBounds, VersionPlan
from tests.factories.archive_cut.history.policy import seal_history
from tests.factories.archive_cut.history.versions import (
    ROOT,
    metadata_versions,
    read_root,
    reference,
)
from tests.factories.archive_cut.layout import (
    index_path,
    page_count,
    page_path,
    page_reference,
)
from tests.factories.archive_cut.manifest import (
    PAGE_SIZE,
    ArchiveFile,
    InvalidArchiveCut,
    PageIndex,
    ReadyCut,
    require_version,
    resolved_marker,
)
from tests.factories.archive_cut.objects import part_epoch
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.inventory_cleanup import CleanupResult, CleanupStatus, server_time


def expected_versions(history: HistoryRetention) -> dict[str, SnapshotRef]:
    expected = {ref.version_id: ref for ref in history.protected}
    expected.update((pin.target.version_id, pin.target) for pin in history.pins)
    return expected


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class VersionSweep:
    cuts: ChangefeedCuts
    page_size: int

    async def _entries(
        self, plan: VersionPlan, index: PageIndex, *, current: bool
    ) -> AsyncGenerator[ArchiveFile]:
        path = index_path(index)
        existing = plan.bounds(path)
        if existing is not None:
            if existing.count != index.file_count:
                raise InvalidArchiveCut("Conflicting historical changefeed index")
            return

        pages = self.cuts.page_store()
        last = ""
        async with pages.open_index(index) as source:
            for position in range(page_count(index)):
                ref = page_reference(source, index, position)
                key = page_path(ref, position)
                bounds = plan.bounds(key)
                if bounds is None:
                    items = await pages.read_page(ref, position)
                    if not items:
                        raise InvalidArchiveCut("Empty historical changefeed page")

                    bounds = PageBounds(
                        count=len(items), first=items[0].key, last=items[-1].key
                    )
                    plan.mark(key, bounds)
                    if current:
                        plan.record_files(items)
                        for item in items:
                            require_version(item.version_id)
                            yield item
                    else:
                        plan.verify_files(items)

                remaining = index.file_count - position * PAGE_SIZE
                if bounds.count != min(PAGE_SIZE, remaining) or bounds.first <= last:
                    raise InvalidArchiveCut("Invalid historical changefeed page")

                last = bounds.last

        plan.mark(path, PageBounds(count=index.file_count, first="", last=last))

    async def _retain(
        self, plan: VersionPlan, ready: ReadyCut, *, current: bool
    ) -> None:
        if ready.index is None:
            raise InvalidArchiveCut("Missing historical changefeed index")

        async with aclosing(
            self._entries(plan, ready.index, current=current)
        ) as entries:
            if current:
                async for _ in self.cuts.verified_entries(ready, entries):
                    pass
            else:
                async for _ in entries:
                    pass

        if ready.cleanup is not None:
            async for _ in self._entries(plan, ready.cleanup.protected, current=False):
                pass

    async def _stage(
        self, plan: VersionPlan, current: ReadyCut, reply: Response
    ) -> HistoryRetention | None:
        window = current.cleanup
        if window is None:
            raise InvalidArchiveCut("Missing versioned cleanup window")

        history = window.history
        if history is None:
            raise InvalidArchiveCut("Missing changefeed history policy")

        head = reference(current, reply)
        now = server_time(reply)
        threshold = now - history.lifetime
        before = head.written_at if head.written_at <= threshold else None
        last_marker = current.marker, current.marker_version, current.resolved

        required = expected_versions(history)
        objects = self.cuts.metadata()
        previous = None
        found_floor = history.before is None
        async for item in metadata_versions(objects, page_size=self.page_size):
            if item.path != ROOT:
                epoch = part_epoch(item.path)
                if epoch is not None and epoch < window.open_epoch:
                    plan.stage(item)
                continue

            if previous is None:
                if item.version_id != head.version_id:
                    return None

                plan.stage(item, expire=False)
                previous = head
                continue

            ready, response = await read_root(self.cuts, item.version_id)
            point = reference(ready, response)
            if point.cut > previous.cut or point.written_at > previous.written_at:
                raise InvalidArchiveCut("Unordered historical changefeed roots")

            previous = point
            if before is None and point.written_at <= threshold:
                before = point.written_at

            if point.written_at == history.before:
                found_floor = True

            pinned = required.pop(item.version_id, None)
            if pinned is not None and point != pinned:
                raise InvalidArchiveCut("Changed pinned changefeed root")

            expired = (
                pinned is None
                and history.before is not None
                and point.written_at < history.before
            )
            plan.stage(item, expire=expired)
            if expired:
                continue

            marker = ready.marker, ready.marker_version, ready.resolved
            if marker != last_marker:
                resolved, _ = await resolved_marker(
                    self.cuts.feed, ready.marker, version_id=ready.marker_version
                )
                if resolved != ready.resolved:
                    raise InvalidArchiveCut("Historical resolved marker mismatch")

                last_marker = marker

            await self._retain(plan, ready, current=False)

        if required or previous is None or not found_floor:
            raise InvalidArchiveCut("Missing retained changefeed root")

        roots = plan.roots()
        async for item in metadata_versions(
            objects, page_size=self.page_size, roots_only=True
        ):
            if next(roots, None) != item:
                return None

        if next(roots, None) is not None:
            return None

        return seal_history(
            head, now, lifetime=history.lifetime, before=before, previous=history
        )

    async def run(
        self, ready: ReadyCut, response: Response
    ) -> tuple[CleanupResult, HistoryRetention | None]:
        window = ready.cleanup
        if window is None:
            raise InvalidArchiveCut("Missing versioned cleanup window")

        deleted = 0
        with VersionPlan.open() as plan:
            await self._retain(plan, ready, current=True)
            history = await self._stage(plan, ready, response)
            if history is None:
                return CleanupResult(status=CleanupStatus.CONFLICT), None

            for item in plan.expired():
                if deleted % self.page_size == 0:
                    _, active = await read_root(self.cuts)
                    if active.headers.get("x-amz-version-id") != response.headers.get(
                        "x-amz-version-id"
                    ):
                        return CleanupResult(
                            status=CleanupStatus.CONFLICT, deleted=deleted
                        ), None

                url = self.cuts.page_store().directory + "/" + item.path
                result = await self.cuts.archive.delete(
                    url,
                    params={"versionId": item.version_id},
                    headers={"If-Match": item.etag},
                )
                if result.status_code in (409, 412):
                    return CleanupResult(
                        status=CleanupStatus.CONFLICT, deleted=deleted
                    ), None

                result.raise_for_status()
                if result.headers.get("x-amz-version-id") != item.version_id:
                    raise InvalidArchiveCut("Unconfirmed changefeed version deletion")

                deleted += 1

        return CleanupResult(status=CleanupStatus.COMPLETED, deleted=deleted), history
