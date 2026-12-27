from builtins import anext
from uuid import UUID

import pytest
from httpx2 import AsyncClient, MockTransport, Request, Response

from tests.factories.archive_cut.listing import archive_objects
from tests.factories.archive_cut.manifest import InvalidArchiveCut, archive_prefix

GENERATION = UUID(int=11)
FILE = f"{archive_prefix(GENERATION)}2026-12-27/00001-domain_events-1.ndjson"
ENTRY = (
    f"<Version><Key>{FILE}</Key><IsLatest>true</IsLatest>"
    "<VersionId>first</VersionId></Version>"
)
NEXT = f"<NextKeyMarker>{FILE}</NextKeyMarker><NextVersionIdMarker>first</NextVersionIdMarker>"


@pytest.mark.parametrize(
    "payload",
    [
        "<ListVersionsResult>",
        "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
        f"<ListVersionsResult>{ENTRY}</ListVersionsResult>",
        f"<ListVersionsResult>{ENTRY}<IsTruncated>true</IsTruncated></ListVersionsResult>",
        f"<ListVersionsResult>{NEXT}<IsTruncated>true</IsTruncated></ListVersionsResult>",
        f"<ListVersionsResult>{ENTRY}{ENTRY}<IsTruncated>false</IsTruncated></ListVersionsResult>",
        f"<ListVersionsResult>{ENTRY.replace('true', 'false')}<IsTruncated>false</IsTruncated></ListVersionsResult>",
    ],
    ids=[
        "broken-xml",
        "wrong-listing",
        "missing-truncation-flag",
        "missing-continuation",
        "empty-continuation",
        "two-current-versions",
        "only-history",
    ],
)
async def test_invalid_page_cannot_supply_files_for_confirmation(payload: str) -> None:
    async def serve(request: Request) -> Response:
        return Response(200, content=payload.encode())

    async with AsyncClient(
        base_url="https://storage.test/feed/",
        transport=MockTransport(serve),
    ) as client:
        with pytest.raises(InvalidArchiveCut):
            await anext(archive_objects(client, GENERATION))


async def test_repeated_cursor_does_not_loop_or_revive_an_old_version() -> None:
    calls = 0

    async def serve(request: Request) -> Response:
        nonlocal calls
        calls += 1
        assert calls <= 2

        entry = ENTRY
        if calls == 2:
            assert request.url.params["key-marker"] == FILE
            assert request.url.params["version-id-marker"] == "first"
            entry = ENTRY.replace("true", "false").replace("first", "older")

        payload = (
            f"<ListVersionsResult>{entry}{NEXT}"
            "<IsTruncated>true</IsTruncated></ListVersionsResult>"
        )
        return Response(200, content=payload.encode())

    async with AsyncClient(
        base_url="https://storage.test/feed/",
        transport=MockTransport(serve),
    ) as client:
        objects = archive_objects(client, GENERATION)
        assert (await anext(objects)).version_id == "first"

        with pytest.raises(InvalidArchiveCut, match="Incomplete"):
            await anext(objects)

        assert calls == 2
