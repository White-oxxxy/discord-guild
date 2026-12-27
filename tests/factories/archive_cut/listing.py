import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID
from xml.etree import ElementTree

from httpx2 import AsyncClient

from tests.factories.archive_cut.manifest import (
    PAGE_SIZE,
    InvalidArchiveCut,
    archive_prefix,
    resolved_timestamp,
    validate_file_key,
    validate_key,
    validate_version,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObjectVersion:
    key: str
    version_id: str | None


def current_versions(
    page: ElementTree.Element, generation: UUID, previous: str
) -> tuple[str, list[ObjectVersion]]:
    current: dict[str, ObjectVersion | None] = {}
    seen: set[str] = set()
    for kind in ("Version", "DeleteMarker"):
        for item in page.findall(f"{{*}}{kind}"):
            key = item.findtext("{*}Key")
            latest = item.findtext("{*}IsLatest")
            if not key or key < previous or latest not in ("true", "false"):
                raise InvalidArchiveCut("Invalid changefeed version listing")

            if key == previous:
                continue

            seen.add(key)
            if latest == "false":
                continue

            if key in current:
                raise InvalidArchiveCut("Ambiguous current changefeed version")

            if kind == "DeleteMarker":
                current[key] = None
                continue

            if key.endswith(".RESOLVED"):
                validate_key(key, generation, ".RESOLVED")
            else:
                validate_file_key(key, generation)

            version = item.findtext("{*}VersionId")
            if version == "null":
                version = None
            validate_version(version)
            current[key] = ObjectVersion(key=key, version_id=version)

    if seen != current.keys():
        raise InvalidArchiveCut("Missing current changefeed version")

    objects = [item for key in sorted(current) if (item := current[key]) is not None]
    return max(seen, default=previous), objects


def next_cursor(
    page: ElementTree.Element, last_key: str, cursor: tuple[str, str]
) -> tuple[str, str] | None:
    truncated = page.findtext("{*}IsTruncated")
    if truncated == "false":
        return None

    key = page.findtext("{*}NextKeyMarker")
    version = page.findtext("{*}NextVersionIdMarker")
    if (
        truncated != "true"
        or not key
        or not version
        or key < max(last_key, cursor[0])
        or (key, version) == cursor
        or (page.find("{*}Version") is None and page.find("{*}DeleteMarker") is None)
    ):
        raise InvalidArchiveCut("Incomplete changefeed version listing")

    return key, version


async def archive_objects(
    client: AsyncClient, generation: UUID, *, page_size: int = PAGE_SIZE
) -> AsyncIterator[ObjectVersion]:
    if not 1 <= page_size <= 1000:
        raise InvalidArchiveCut("Invalid changefeed listing page size")

    params = {
        "versions": "",
        "prefix": archive_prefix(generation),
        "max-keys": str(page_size),
    }
    previous = ""
    cursor = ("", "")
    while True:
        response = await client.get("", params=params)
        response.raise_for_status()
        try:
            page = ElementTree.fromstring(response.content)
        except ElementTree.ParseError as error:
            raise InvalidArchiveCut("Invalid changefeed version listing") from error

        if page.tag.rsplit("}", 1)[-1] != "ListVersionsResult":
            raise InvalidArchiveCut("Expected a version listing")

        previous, objects = current_versions(page, generation, previous)
        following = next_cursor(page, previous, cursor)

        for item in objects:
            yield item

        if following is None:
            return

        cursor = following
        params["key-marker"], params["version-id-marker"] = cursor


async def wait_for_cut(client: AsyncClient, cut: Decimal, generation: UUID) -> str:
    async with asyncio.timeout(45):
        while True:
            marker = None
            async for item in archive_objects(client, generation):
                if item.key.endswith(".RESOLVED"):
                    marker = item.key

            if marker is not None and await resolved_timestamp(client, marker) > cut:
                return marker

            await asyncio.sleep(0.25)
