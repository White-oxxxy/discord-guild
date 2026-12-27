from dataclasses import dataclass, replace
from datetime import timedelta

from httpx2 import Response

from tests.factories.archive_cut.history.model import HistoryRetention
from tests.factories.archive_cut.history.policy import initial_history
from tests.factories.archive_cut.history.sweep import VersionSweep
from tests.factories.archive_cut.history.versions import HistoryHeadChanged
from tests.factories.archive_cut.layout import Buffer, page_count, page_reference
from tests.factories.archive_cut.manifest import (
    MAX_EPOCH,
    ArchiveWindow,
    InvalidArchiveCut,
    PageIndex,
    ReadyCut,
    require_version,
)
from tests.factories.archive_cut.objects import ArchiveObjects
from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.inventory_checkpoint import match_checkpoint
from tests.factories.inventory_cleanup import CleanupResult, CleanupStatus, server_time


def validate_references(
    active: PageIndex, source: Buffer, window: ArchiveWindow, protected: Buffer
) -> None:
    for position in range(page_count(active)):
        ref = page_reference(source, active, position)
        if ref.epoch == window.open_epoch:
            continue

        if position >= page_count(window.protected) or ref != page_reference(
            protected, window.protected, position
        ):
            raise InvalidArchiveCut("Unprotected changefeed page")


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ArchiveCollector:
    cuts: ChangefeedCuts
    grace: timedelta
    page_size: int = 100
    history_lifetime: timedelta | None = None

    async def _read(self) -> tuple[ReadyCut, Response]:
        ready, response = await self.cuts.read_manifest()
        if ready is None or ready.index is None:
            raise InvalidArchiveCut("Missing paged changefeed manifest")

        if self.history_lifetime is not None:
            if ready.format_version not in (2, 4):
                raise InvalidArchiveCut("Cannot switch an existing cleanup window")

            require_version(response.headers.get("x-amz-version-id"))
            require_version(ready.marker_version)

        history = ready.cleanup.history if ready.cleanup else None
        if history is not None and history.lifetime != self.history_lifetime:
            raise InvalidArchiveCut("Conflicting changefeed retention policy")

        match_checkpoint(response)
        return ready, response

    async def _seal(
        self, ready: ReadyCut, response: Response, history: HistoryRetention | None
    ) -> ReadyCut:
        index = ready.index
        if index is None:
            raise InvalidArchiveCut("Missing changefeed index")

        if ready.cleanup is None:
            if self.history_lifetime is not None:
                history = await initial_history(
                    self.cuts,
                    ready,
                    response,
                    lifetime=self.history_lifetime,
                    page_size=self.page_size,
                )

            pages = self.cuts.page_store()
            async with pages.open_index(index) as source:
                entries = self.cuts.verified_entries(
                    ready,
                    pages.files(ready, source),
                    require_versions=self.history_lifetime is not None,
                )
                index = await pages.write(entries, index, source, epoch=1)

            epoch = 2
        else:
            epoch = ready.cleanup.open_epoch + 1

        if self.history_lifetime is not None and history is None:
            raise InvalidArchiveCut("Missing next changefeed retention boundary")

        window = ArchiveWindow(open_epoch=epoch, protected=index, history=history)
        return replace(
            ready, format_version=4 if history else 3, index=index, cleanup=window
        )

    async def _verify(
        self, ready: ReadyCut, window: ArchiveWindow, protected: Buffer
    ) -> None:
        if ready.index is None:
            raise InvalidArchiveCut("Missing changefeed index")

        pages = self.cuts.page_store()
        if ready.index == window.protected:
            files = pages.indexed_files(window.protected, protected)
            async for _ in self.cuts.verified_entries(ready, files):
                pass
            return

        async with pages.open_index(ready.index) as source:
            validate_references(ready.index, source, window, protected)
            files = pages.indexed_files(
                ready.index, source, check_also=(window.protected, protected)
            )
            async for _ in self.cuts.verified_entries(ready, files):
                pass

    async def _sweep(
        self, ready: ReadyCut, window: ArchiveWindow, objects: ArchiveObjects
    ) -> CleanupResult:
        deleted = 0
        pages = self.cuts.page_store()
        async with pages.open_index(window.protected) as protected:
            await self._verify(ready, window, protected)

            async for candidates in objects.candidates(
                window, protected, self.page_size
            ):
                current, _ = await self._read()
                if current.cleanup != window:
                    return CleanupResult(status=CleanupStatus.CONFLICT, deleted=deleted)

                for url, etag in candidates:
                    result = await self.cuts.archive.delete(
                        url, headers={"If-Match": etag}
                    )
                    if result.status_code in (409, 412):
                        return CleanupResult(
                            status=CleanupStatus.CONFLICT, deleted=deleted
                        )

                    result.raise_for_status()
                    deleted += 1

        return CleanupResult(status=CleanupStatus.COMPLETED, deleted=deleted)

    async def run(self) -> CleanupResult:
        if (
            self.grace <= timedelta()
            or not 1 <= self.page_size <= 1000
            or (
                self.history_lifetime is not None
                and self.history_lifetime <= timedelta()
            )
        ):
            raise InvalidArchiveCut("Invalid changefeed cleanup limits")

        ready, response = await self._read()
        window = ready.cleanup
        if window is not None and window.delete_after is not None:
            if server_time(response) <= window.delete_after:
                return CleanupResult(status=CleanupStatus.WAITING)

            if window.open_epoch == MAX_EPOCH:
                raise InvalidArchiveCut("Changefeed cleanup epochs exhausted")

        objects = self.cuts.metadata()
        if self.history_lifetime is None:
            await objects.require_unversioned()
        else:
            await self.cuts.require_versioning()
        result = CleanupResult(status=CleanupStatus.SEALED)
        history = None

        if window is not None and window.delete_after is not None:
            if window.history is None:
                result = await self._sweep(ready, window, objects)
            else:
                sweep = VersionSweep(cuts=self.cuts, page_size=self.page_size)
                result, history = await sweep.run(ready, response)

            if result.status == CleanupStatus.CONFLICT:
                return result

            if window.history is None:
                ready, response = await self._read()
                if ready.cleanup != window:
                    return replace(result, status=CleanupStatus.CONFLICT)

        if window is None or window.delete_after is not None:
            try:
                sealed = await self._seal(ready, response, history)
            except HistoryHeadChanged:
                return replace(result, status=CleanupStatus.CONFLICT)

            if not await self.cuts.publish_manifest(sealed, response):
                return replace(result, status=CleanupStatus.CONFLICT)

            ready, response = await self._read()
            window = sealed.cleanup
            if ready.cleanup != window:
                return replace(result, status=CleanupStatus.CONFLICT)

        if window is None:
            raise InvalidArchiveCut("Missing changefeed cleanup window")

        timed = replace(window, delete_after=server_time(response) + self.grace)
        if not await self.cuts.publish_manifest(
            replace(ready, cleanup=timed), response
        ):
            return replace(result, status=CleanupStatus.CONFLICT)

        return result
