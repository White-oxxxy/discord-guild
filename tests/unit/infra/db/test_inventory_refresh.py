from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from uuid import UUID

import pytest
from httpx2 import AsyncClient, MockTransport, Request, Response

from tests.factories.inventory_checkpoint import (
    Checkpoint,
    CleanupWindow,
    InvalidCheckpoint,
    match_checkpoint,
    object_etag,
    same_generation,
)
from tests.factories.s3_inventory import read_files

POINTER = Checkpoint(
    generation=UUID(int=1),
    cut=Decimal("100.01"),
    size=32,
    heads=sha256(b"heads").hexdigest(),
    blocks=sha256(b"blocks").hexdigest(),
    scope="scope",
)


def test_same_generation_survives_cut_and_cleanup_updates() -> None:
    window = CleanupWindow(open_epoch=1, protected=POINTER.generation)
    advanced = replace(POINTER, cut=Decimal("101.02"), cleanup=window)

    assert same_generation(POINTER, advanced)


@pytest.mark.parametrize(
    "other",
    [
        replace(POINTER, generation=UUID(int=2)),
        replace(POINTER, scope="other"),
        replace(POINTER, upload_epoch=1),
        replace(POINTER, format_version=2),
        replace(POINTER, layout_revision=2),
        replace(POINTER, size=64),
        replace(POINTER, heads="a" * 64),
        replace(POINTER, blocks="b" * 64),
    ],
)
def test_verified_generation_is_bound_to_paths_hashes_and_layout(
    other: Checkpoint,
) -> None:
    assert not same_generation(POINTER, other)


@pytest.mark.parametrize("etag", [None, "*", "value", 'W/"weak"', '"one", "two"', '""'])
def test_missing_or_unusable_etag_cannot_guard_a_write(etag: str | None) -> None:
    response = Response(200, headers={"etag": etag} if etag else {})

    assert object_etag(response) is None
    with pytest.raises(InvalidCheckpoint, match="strong checkpoint ETag"):
        match_checkpoint(response)


async def test_conditional_read_revalidates_both_files_independently(
    tmp_path: Path,
) -> None:
    requests = []

    def respond(request: Request) -> Response:
        name = request.url.path.split("/")[-1]
        tag = request.headers.get("if-none-match")
        requests.append((name, tag))

        if tag and name == "heads":
            return Response(304, headers={"etag": tag})

        version = "new" if tag else "first"
        return Response(
            200, content=name.encode(), headers={"etag": f'"{version}-{name}"'}
        )

    async with AsyncClient(
        base_url="https://test.invalid", transport=MockTransport(respond)
    ) as client:
        first = await read_files(client, POINTER)
        verified = await read_files(client, POINTER, previous=first)
        assert verified.heads_etag == '"first-heads"'
        assert verified.blocks_etag == '"new-blocks"'

        await read_files(client, POINTER, tmp_path, previous=verified)
        await read_files(
            client, replace(POINTER, generation=UUID(int=2)), previous=first
        )

    assert requests == [
        ("heads", None),
        ("blocks", None),
        ("heads", '"first-heads"'),
        ("blocks", '"first-blocks"'),
        ("heads", None),
        ("blocks", None),
        ("heads", None),
        ("blocks", None),
    ]
    assert (tmp_path / "heads").read_bytes() == b"heads"
    assert (tmp_path / "blocks").read_bytes() == b"blocks"


@pytest.mark.parametrize("etag", [None, 'W/"weak"'])
async def test_no_strong_file_etag_requires_full_read(etag: str | None) -> None:
    def respond(request: Request) -> Response:
        assert "if-none-match" not in request.headers
        name = request.url.path.split("/")[-1]
        headers = {"etag": etag} if etag else {}
        return Response(200, content=name.encode(), headers=headers)

    async with AsyncClient(
        base_url="https://test.invalid", transport=MockTransport(respond)
    ) as client:
        first = await read_files(client, POINTER)
        assert first.heads_etag is None and first.blocks_etag is None
        assert await read_files(client, POINTER, previous=first) == first


@pytest.mark.parametrize("on_first_read", [True, False])
async def test_unexpected_not_modified_never_verifies_a_file(
    on_first_read: bool,
) -> None:
    def respond(request: Request) -> Response:
        if on_first_read or "if-none-match" in request.headers:
            return Response(304, headers={"etag": '"other"'})

        name = request.url.path.split("/")[-1]
        return Response(200, content=name.encode(), headers={"etag": '"first"'})

    async with AsyncClient(
        base_url="https://test.invalid", transport=MockTransport(respond)
    ) as client:
        previous = None if on_first_read else await read_files(client, POINTER)
        with pytest.raises(InvalidCheckpoint, match="Unconfirmed inventory object"):
            await read_files(client, POINTER, previous=previous)
