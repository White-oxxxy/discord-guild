from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Self
from uuid import UUID

from httpx2 import AsyncClient, Response, TransportError
from msgspec import DecodeError, json
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.factories.archive_cut.manifest import (
    ArchiveFile,
    ArchiveOrigin,
    InvalidArchiveCut,
    ReadyCut,
    encode_manifest,
    require_version,
    resolved_marker,
    validate_header,
    validate_key,
    validate_manifest,
)
from tests.factories.archive_cut.objects import (
    ArchiveObjects,
    require_bucket_versioning,
)
from tests.factories.archive_cut.pages import ArchivePages
from tests.factories.archive_cut.verification import verified_files
from tests.factories.inventory_checkpoint import inventory_scope, match_checkpoint
from tests.factories.inventory_pages import ProgressHook
from tests.factories.s3_inventory import storage


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ChangefeedJob:
    endpoint: str
    job_id: int
    generation: UUID


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ChangefeedCuts:
    engine: AsyncEngine
    feed: AsyncClient
    archive: AsyncClient
    checkpoint: str
    origin: ArchiveOrigin
    url: str

    @classmethod
    async def open(
        cls,
        *,
        engine: AsyncEngine,
        feed: AsyncClient,
        archive: AsyncClient,
        checkpoint: str,
        job_id: int,
        generation: UUID,
    ) -> Self:
        if type(job_id) is not int or job_id <= 0 or not generation.int:
            raise InvalidArchiveCut("Invalid changefeed identity")

        async with engine.connect() as connection:
            result = await connection.exec_driver_sql(
                "SELECT crdb_internal.cluster_id() AS cluster_id, oid AS database_id "
                "FROM pg_database "
                "WHERE datname = current_database()"
            )
            identity = result.mappings().one()

        origin = ArchiveOrigin(
            cluster_id=identity["cluster_id"],
            database_id=identity["database_id"],
            job_id=job_id,
            generation=generation,
            bucket=feed.base_url.path,
            scope=inventory_scope(archive, checkpoint),
        )
        directory, _, _ = checkpoint.rpartition("/")
        return cls(
            engine=engine,
            feed=feed,
            archive=archive,
            checkpoint=checkpoint,
            origin=origin,
            url=f"{directory}/{origin.scope}/ready.json",
        )

    def page_store(self) -> ArchivePages:
        return ArchivePages(
            client=self.archive,
            directory=self.url.rpartition("/")[0],
            origin=self.origin,
        )

    def metadata(self) -> ArchiveObjects:
        return ArchiveObjects.from_manifest(self.archive, self.url, self.origin.scope)

    async def require_versioning(self) -> None:
        await self.metadata().require_versioning()
        await require_bucket_versioning(self.feed, "")

    async def read_manifest(
        self, *, version_id: str | None = None
    ) -> tuple[ReadyCut | None, Response]:
        params = {"versionId": version_id} if version_id is not None else None
        response = await self.archive.get(self.url, params=params)
        if version_id is not None and response.status_code == 404:
            raise InvalidArchiveCut("Missing historical changefeed root")

        if (
            response.status_code == 404
            and b"<Code>NoSuchKey</Code>" in response.content
        ):
            return None, response

        response.raise_for_status()
        if version_id is not None and version_id != response.headers.get(
            "x-amz-version-id"
        ):
            raise InvalidArchiveCut("Unexpected changefeed root version")

        try:
            ready = json.decode(response.content, type=ReadyCut)
        except DecodeError as error:
            raise InvalidArchiveCut("Invalid changefeed manifest") from error

        validate_manifest(ready, self.origin)
        if ready.format_version == 4:
            require_version(response.headers.get("x-amz-version-id"))

        return ready, response

    async def pending(self, after: Decimal) -> ReadyCut | None:
        ready, _ = await self.read_manifest()
        if ready is None or ready.cut == after:
            return None

        if ready.cut < after:
            raise InvalidArchiveCut("Changefeed cut regressed")

        return ready

    async def latest(
        self, after: Decimal, *, on_progress: ProgressHook | None = None
    ) -> ReadyCut | None:
        ready = await self.pending(after)
        if ready is None:
            return None

        await self._verify(ready, on_progress=on_progress)
        return ready

    async def audit(self) -> ReadyCut:
        ready, _ = await self.read_manifest()
        if ready is None:
            raise InvalidArchiveCut("Missing changefeed manifest")

        await self._verify(ready, audit=True)
        return ready

    async def entries(self, ready: ReadyCut) -> AsyncIterator[ArchiveFile]:
        validate_manifest(ready, self.origin)
        pages = self.page_store()
        async with pages.open_index(ready.index) as source:
            async for entry in pages.files(ready, source):
                yield entry

    async def verified_entries(
        self,
        ready: ReadyCut,
        files: AsyncIterator[ArchiveFile],
        *,
        audit: bool = False,
        require_versions: bool = False,
        on_progress: ProgressHook | None = None,
    ) -> AsyncIterator[ArchiveFile]:
        resolved, version = await resolved_marker(self.feed, ready.marker)
        if resolved != ready.resolved or (
            ready.marker_version is not None and version != ready.marker_version
        ):
            raise InvalidArchiveCut("Changed resolved marker")

        async for entry in verified_files(
            self.feed,
            self.origin.generation,
            files,
            audit=audit,
            require_versions=require_versions or ready.format_version == 4,
            on_progress=on_progress,
        ):
            yield entry

    async def _verify(
        self,
        ready: ReadyCut,
        *,
        audit: bool = False,
        on_progress: ProgressHook | None = None,
    ) -> None:
        pages = self.page_store()
        async with pages.open_index(ready.index) as source:
            async for _ in self.verified_entries(
                ready, pages.files(ready, source), audit=audit, on_progress=on_progress
            ):
                pass

    async def next_cut(
        self, after: Decimal, *, on_progress: ProgressHook | None = None
    ) -> Decimal | None:
        ready = await self.latest(after, on_progress=on_progress)
        return ready.cut if ready is not None else None

    async def confirm(
        self,
        *,
        cut: Decimal,
        marker: str,
        files: Mapping[str, str] | None = None,
        initialize: bool = False,
    ) -> None:
        validate_key(marker, self.origin.generation, ".RESOLVED")
        resolved, version = await resolved_marker(self.feed, marker)
        header = ReadyCut(
            format_version=2,
            origin=self.origin,
            cut=cut,
            marker=marker,
            resolved=resolved,
            marker_version=version,
        )
        validate_header(header, self.origin)

        current, response = await self.read_manifest()
        if current is None:
            if files is None and not initialize:
                raise InvalidArchiveCut("Missing previous changefeed manifest")

            await self.metadata().require_unused_epochs()

        for _ in range(4):
            if current is not None and current.format_version == 4:
                await self.require_versioning()

            ready = await self._prepare(header, current, files)
            if current == ready:
                return

            try:
                if await self.publish_manifest(ready, response if current else None):
                    return
            except TransportError as error:
                failure = error
            else:
                failure = None

            stored, response = await self.read_manifest()
            if stored == ready:
                return

            if stored is None or stored.cut > cut or stored.cleanup == ready.cleanup:
                raise InvalidArchiveCut("Unconfirmed changefeed cut") from failure

            current = stored

        raise InvalidArchiveCut("Changefeed cleanup kept changing")

    async def _prepare(
        self,
        header: ReadyCut,
        current: ReadyCut | None,
        files: Mapping[str, str] | None,
    ) -> ReadyCut:
        if current is not None:
            if current.cut > header.cut:
                raise InvalidArchiveCut("Stale changefeed cut")

            if current.cut == header.cut and (
                current.marker != header.marker
                or current.resolved != header.resolved
                or (
                    current.marker_version is not None
                    and current.marker_version != header.marker_version
                )
            ):
                raise InvalidArchiveCut("Conflicting changefeed cut")

        pages = self.page_store()
        previous = current.index if current else None
        window = current.cleanup if current else None
        version = max(2, current.format_version) if current else 2
        async with pages.open_index(previous) as source:
            entries = verified_files(
                self.feed,
                self.origin.generation,
                pages.files(current, source),
                expected=files,
                require_versions=version == 4,
                extend=current is None or header.cut > current.cut,
            )
            index = await pages.write(
                entries, previous, source, epoch=window.open_epoch if window else 0
            )

        if current and current.cut == header.cut and previous and previous != index:
            raise InvalidArchiveCut("Conflicting changefeed cut")

        return replace(header, format_version=version, index=index, cleanup=window)

    async def publish_manifest(
        self, ready: ReadyCut, previous: Response | None
    ) -> bool:
        validate_manifest(ready, self.origin)
        if ready.format_version == 4:
            await self.require_versioning()

        headers = (
            match_checkpoint(previous)
            if previous is not None
            else {"If-None-Match": "*"}
        )
        result = await self.archive.put(
            self.url, content=encode_manifest(ready), headers=headers
        )
        if result.status_code in (409, 412):
            return False

        result.raise_for_status()
        if ready.format_version == 4:
            require_version(result.headers.get("x-amz-version-id"))

        return True


@asynccontextmanager
async def open_cuts(
    engine: AsyncEngine, endpoint: str, checkpoint: str, job: ChangefeedJob
) -> AsyncIterator[ChangefeedCuts]:
    async with storage(endpoint) as archive, storage(job.endpoint) as feed:
        yield await ChangefeedCuts.open(
            engine=engine,
            feed=feed,
            archive=archive,
            checkpoint=checkpoint,
            job_id=job.job_id,
            generation=job.generation,
        )
