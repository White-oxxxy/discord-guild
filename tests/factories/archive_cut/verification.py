from builtins import anext
from collections.abc import AsyncIterator, Mapping
from hashlib import sha256
from uuid import UUID

from httpx2 import AsyncClient

from tests.factories.archive_cut.listing import ObjectVersion, archive_objects
from tests.factories.archive_cut.manifest import ArchiveFile, InvalidArchiveCut
from tests.factories.inventory_pages import ProgressHook
from tests.factories.s3_inventory import CHUNK


async def checksum(client: AsyncClient, item: ObjectVersion) -> str:
    async with client.stream("GET", item.key) as response:
        if response.status_code == 404:
            raise InvalidArchiveCut("Missing changefeed file")

        response.raise_for_status()
        version = response.headers.get("x-amz-version-id")
        if item.version_id is not None and version != item.version_id:
            raise InvalidArchiveCut("Changed changefeed file during verification")

        digest = sha256()
        async for chunk in response.aiter_bytes(CHUNK):
            digest.update(chunk)

        return digest.hexdigest()


async def verified_digest(
    client: AsyncClient,
    item: ObjectVersion,
    known: ArchiveFile | None,
    *,
    audit: bool,
) -> str:
    if known is not None and known.version_id is not None:
        if known.version_id != item.version_id:
            raise InvalidArchiveCut("Changed changefeed file version")

        if not audit:
            return known.digest

    digest = await checksum(client, item)
    if known is not None and known.digest != digest:
        raise InvalidArchiveCut("Changed changefeed file")

    return digest


async def verified_files(
    client: AsyncClient,
    generation: UUID,
    previous: AsyncIterator[ArchiveFile],
    *,
    extend: bool = False,
    expected: Mapping[str, str] | None = None,
    audit: bool = False,
    require_versions: bool = False,
    on_progress: ProgressHook | None = None,
) -> AsyncIterator[ArchiveFile]:
    missing = (
        "Changefeed lost previously confirmed files"
        if extend
        else "Missing changefeed file"
    )
    prior = await anext(previous, None)
    count = 0

    async for item in archive_objects(client, generation):
        if item.key.endswith(".RESOLVED"):
            continue

        if prior is not None and prior.key < item.key:
            raise InvalidArchiveCut(missing)

        known = prior if prior is not None and prior.key == item.key else None
        if known is None and not extend:
            continue

        if require_versions and item.version_id is None:
            raise InvalidArchiveCut("Unversioned changefeed file")

        if expected is not None and item.key not in expected:
            raise InvalidArchiveCut("Incomplete changefeed manifest")

        digest = await verified_digest(client, item, known, audit=audit)
        if expected is not None and expected[item.key] != digest:
            raise InvalidArchiveCut("Changed changefeed file")

        if on_progress is not None:
            await on_progress()

        yield ArchiveFile(key=item.key, digest=digest, version_id=item.version_id)
        count += 1
        if known is not None:
            prior = await anext(previous, None)

    if prior is not None:
        raise InvalidArchiveCut(missing)

    if expected is not None and count != len(expected):
        raise InvalidArchiveCut("Incomplete changefeed manifest")
