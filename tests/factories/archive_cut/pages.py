from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from hashlib import sha256
from io import BytesIO
from tempfile import SpooledTemporaryFile

from httpx2 import AsyncClient, TransportError
from msgspec import DecodeError, json

from tests.factories.archive_cut.layout import (
    Buffer,
    PageReference,
    encode_reference,
    index_path,
    page_count,
    page_path,
    page_reference,
    reference_size,
)
from tests.factories.archive_cut.manifest import (
    PAGE_SIZE,
    ArchiveFile,
    ArchiveOrigin,
    InvalidArchiveCut,
    PageIndex,
    ReadyCut,
    validate_digest,
    validate_file_key,
    validate_version,
)
from tests.factories.s3_inventory import CHUNK


def page_end(
    index: PageIndex, position: int, entries: tuple[ArchiveFile, ...], previous: str
) -> str:
    remaining = index.file_count - position * PAGE_SIZE
    if len(entries) != min(PAGE_SIZE, remaining):
        raise InvalidArchiveCut("Incomplete changefeed page")

    if entries[0].key <= previous:
        raise InvalidArchiveCut("Unordered changefeed page")

    return entries[-1].key


async def chunks(source: Buffer) -> AsyncIterator[bytes]:
    source.seek(0)
    while data := source.read(CHUNK):
        yield data


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ArchivePages:
    client: AsyncClient
    directory: str
    origin: ArchiveOrigin

    async def _read(self, path: str, digest: str, output: Buffer, limit: int) -> None:
        name = path.split("/")[-2]
        checksum = sha256()
        url = f"{self.directory}/{path}"
        async with self.client.stream("GET", url) as response:
            if response.status_code == 404:
                raise InvalidArchiveCut(f"Missing changefeed {name}")

            response.raise_for_status()
            async for chunk in response.aiter_bytes(CHUNK):
                if output.tell() + len(chunk) > limit:
                    raise InvalidArchiveCut(f"Oversized changefeed {name}")

                checksum.update(chunk)
                output.write(chunk)

        if checksum.hexdigest() != digest:
            raise InvalidArchiveCut(f"Damaged changefeed {name}")

    async def _store(self, path: str, digest: str, source: Buffer) -> None:
        length = source.tell()
        url = f"{self.directory}/{path}"
        try:
            response = await self.client.put(
                url,
                headers={"If-None-Match": "*", "Content-Length": str(length)},
                content=chunks(source),
            )
        except TransportError:
            pass
        else:
            if response.status_code not in (409, 412):
                response.raise_for_status()
                return

        with SpooledTemporaryFile(max_size=CHUNK, mode="w+b") as stored:
            await self._read(path, digest, stored, length)

    @asynccontextmanager
    async def open_index(self, index: PageIndex | None) -> AsyncIterator[Buffer]:
        with SpooledTemporaryFile(max_size=CHUNK, mode="w+b") as source:
            if index is not None:
                size = page_count(index) * reference_size(index.epoch)
                await self._read(index_path(index), index.digest, source, size)
                if source.tell() != size:
                    raise InvalidArchiveCut("Incomplete changefeed index")

            yield source

    async def files(
        self, current: ReadyCut | None, source: Buffer
    ) -> AsyncIterator[ArchiveFile]:
        if current is None:
            return

        if current.files is not None:
            for key, digest in sorted(current.files.items()):
                yield ArchiveFile(key=key, digest=digest, version_id=None)
            return

        if current.index is None:
            raise InvalidArchiveCut("Missing changefeed index")

        async for entry in self.indexed_files(current.index, source):
            yield entry

    async def read_page(
        self, ref: PageReference, position: int
    ) -> tuple[ArchiveFile, ...]:
        path = page_path(ref, position)
        with BytesIO() as raw:
            await self._read(path, ref.digest, raw, PAGE_SIZE * 4096)
            try:
                page = json.decode(raw.getvalue(), type=tuple[ArchiveFile, ...])
            except DecodeError as error:
                raise InvalidArchiveCut("Invalid changefeed page") from error

        last = ""
        for entry in page:
            validate_file_key(entry.key, self.origin.generation)
            validate_digest(entry.digest)
            validate_version(entry.version_id)
            if entry.key <= last:
                raise InvalidArchiveCut("Unordered changefeed page")

            last = entry.key

        return page

    async def indexed_files(
        self,
        index: PageIndex,
        source: Buffer,
        *,
        check_also: tuple[PageIndex, Buffer] | None = None,
    ) -> AsyncIterator[ArchiveFile]:
        last = ""
        other_last = ""
        for position in range(page_count(index)):
            ref = page_reference(source, index, position)
            page = await self.read_page(ref, position)
            last = page_end(index, position, page, last)

            if check_also is not None and position < page_count(check_also[0]):
                other, buffer = check_also
                other_ref = page_reference(buffer, other, position)
                other_page = page
                if other_ref != ref:
                    other_page = await self.read_page(other_ref, position)

                other_last = page_end(other, position, other_page, other_last)

            for entry in page:
                yield entry

    async def _write_page(
        self,
        batch: list[ArchiveFile],
        position: int,
        epoch: int,
        previous: PageIndex | None,
        source: Buffer,
    ) -> PageReference:
        data = json.encode(batch)
        digest = sha256(data).hexdigest()

        if previous is not None and position < page_count(previous):
            old = page_reference(source, previous, position)
            if old.digest == digest and (old.epoch > 0 or epoch == 0):
                return old

        ref = PageReference(epoch=epoch, digest=digest)
        with BytesIO() as body:
            body.write(data)
            await self._store(page_path(ref, position), digest, body)

        return ref

    async def write(
        self,
        entries: AsyncIterator[ArchiveFile],
        previous: PageIndex | None,
        source: Buffer,
        *,
        epoch: int = 0,
    ) -> PageIndex:
        if previous is not None and previous.epoch > epoch:
            raise InvalidArchiveCut("Changefeed upload epoch regressed")

        batch: list[ArchiveFile] = []
        checksum = sha256()
        count = 0

        with SpooledTemporaryFile(max_size=CHUNK, mode="w+b") as index:

            async def flush() -> None:
                position = index.tell() // reference_size(epoch)
                ref = await self._write_page(batch, position, epoch, previous, source)
                record = encode_reference(ref)
                index.write(record)
                checksum.update(record)
                batch.clear()

            async for item in entries:
                count += 1
                batch.append(item)
                if len(batch) == PAGE_SIZE:
                    await flush()

            if not count:
                raise InvalidArchiveCut("Empty changefeed manifest")

            if batch:
                await flush()

            result = PageIndex(
                digest=checksum.hexdigest(), file_count=count, epoch=epoch
            )
            if (
                previous is not None
                and previous.file_count == count
                and previous.digest == result.digest
            ):
                return previous

            await self._store(index_path(result), result.digest, index)
            return result
