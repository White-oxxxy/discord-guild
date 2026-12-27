import re
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Self
from urllib.parse import urlsplit
from xml.etree import ElementTree

from httpx2 import AsyncClient, Response

from tests.factories.archive_cut.layout import (
    Buffer,
    index_path,
    page_count,
    page_path,
    page_reference,
)
from tests.factories.archive_cut.manifest import ArchiveWindow, InvalidArchiveCut


def part_epoch(key: str) -> int | None:
    if re.fullmatch(r"(?:index|page)/[0-9a-f]{64}", key):
        return 0

    match = re.fullmatch(
        r"epoch/([0-9]{20})/(?:index/|page/([0-9]{20})-)[0-9a-f]{64}", key
    )
    if not match or int(match[1]) == 0:
        return None

    return int(match[1])


def eligible(key: str, window: ArchiveWindow, protected: Buffer) -> bool:
    epoch = part_epoch(key)
    if epoch is None or epoch >= window.open_epoch:
        return False

    if epoch == 0:
        return True

    index = window.protected
    if "/index/" in key:
        return key != index_path(index)

    position = int(key.rsplit("/", 1)[-1].split("-", 1)[0])
    if position >= page_count(index):
        return True

    ref = page_reference(protected, index, position)
    return key != page_path(ref, position)


def document(response: Response, expected: str) -> ElementTree.Element:
    response.raise_for_status()
    try:
        root = ElementTree.fromstring(response.content)
    except ElementTree.ParseError as error:
        raise InvalidArchiveCut("Invalid changefeed metadata response") from error

    if root.tag.rsplit("}", 1)[-1] != expected:
        raise InvalidArchiveCut("Unexpected changefeed metadata response")

    return root


async def require_bucket_versioning(client: AsyncClient, bucket: str) -> None:
    response = await client.get(bucket, params={"versioning": ""})
    root = document(response, "VersioningConfiguration")
    if root.findtext("{*}Status") != "Enabled":
        raise InvalidArchiveCut("Changefeed bucket versioning is not enabled")


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ArchiveObjects:
    client: AsyncClient
    bucket: str
    prefix: str

    @classmethod
    def from_manifest(cls, client: AsyncClient, url: str, scope: str) -> Self:
        parts = urlsplit(url)
        bucket, _, path = parts.path.removeprefix("/").partition("/")
        if (
            not parts.netloc
            or parts.query
            or parts.fragment
            or not re.fullmatch(r"[a-z0-9][a-z0-9.-]+", bucket)
            or not re.fullmatch(r"[0-9a-f]{64}", scope)
            or not re.fullmatch(rf"(?:[a-zA-Z0-9_-]+/)*{scope}/ready\.json", path)
        ):
            raise InvalidArchiveCut("Unknown changefeed metadata location")

        return cls(
            client=client,
            bucket=f"{parts.scheme}://{parts.netloc}/{bucket}/",
            prefix=path.removesuffix("ready.json"),
        )

    async def require_unversioned(self) -> None:
        response = await self.client.get(self.bucket, params={"versioning": ""})
        root = document(response, "VersioningConfiguration")
        if len(root) or (root.text or "").strip():
            raise InvalidArchiveCut(
                "Versioned changefeed metadata needs retention rules"
            )

    async def require_versioning(self) -> None:
        await require_bucket_versioning(self.client, self.bucket)

    async def require_unused_epochs(self) -> None:
        prefix = f"{self.prefix}epoch/"
        response = await self.client.get(
            self.bucket, params={"list-type": "2", "prefix": prefix, "max-keys": "1"}
        )
        page = document(response, "ListBucketResult")
        if (
            page.findtext("{*}Prefix") != prefix
            or page.findtext("{*}IsTruncated") != "false"
            or page.findtext("{*}KeyCount") != "0"
            or page.find("{*}Contents") is not None
        ):
            raise InvalidArchiveCut("Cannot reset changefeed cleanup epochs")

    async def candidates(
        self, window: ArchiveWindow, protected: Buffer, page_size: int
    ) -> AsyncIterator[list[tuple[str, str]]]:
        params = {"list-type": "2", "prefix": self.prefix, "max-keys": str(page_size)}
        while True:
            response = await self.client.get(self.bucket, params=params)
            page = document(response, "ListBucketResult")
            items = page.findall("{*}Contents")
            truncated = page.findtext("{*}IsTruncated")
            if (
                truncated not in ("true", "false")
                or (truncated == "true" and not items)
                or len(items) > page_size
                or page.findtext("{*}KeyCount") != str(len(items))
                or page.findtext("{*}Prefix") != self.prefix
            ):
                raise InvalidArchiveCut("Incomplete changefeed metadata listing")

            selected: list[tuple[str, str]] = []
            previous = params.get("start-after", "")
            for item in items:
                key = item.findtext("{*}Key")
                if not key or key <= previous or not key.startswith(self.prefix):
                    raise InvalidArchiveCut("Invalid changefeed metadata key")

                previous = key
                if not eligible(key.removeprefix(self.prefix), window, protected):
                    continue

                etag = item.findtext("{*}ETag")
                if not etag or not re.fullmatch(r'"[!#-~]+"', etag):
                    raise InvalidArchiveCut("Missing changefeed metadata ETag")

                selected.append((self.bucket + key, etag))

            if selected:
                yield selected

            if truncated == "false":
                return

            params["start-after"] = previous
