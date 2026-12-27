from collections.abc import AsyncIterator
from contextlib import nullcontext
from dataclasses import dataclass, replace
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from httpx2 import AsyncClient, TransportError

from tests.factories.inventory_checkpoint import (
    Checkpoint,
    InvalidCheckpoint,
    encode_checkpoint,
    inventory_directory,
    inventory_scope,
    match_checkpoint,
    object_etag,
    read_checkpoint,
    require_writer,
    same_generation,
    validate_checkpoint,
)
from tests.factories.paged_inventory import InventoryVersion, Receipt, version_of
from tests.factories.stable_blocks import BLOCK

CHUNK = 64 * 1024


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class VerifiedFiles:
    pointer: Checkpoint
    heads_etag: str | None
    blocks_etag: str | None


def matches_inventory(pointer: Checkpoint, source: InventoryVersion) -> bool:
    return (
        pointer.layout_revision == source.layout_revision
        and pointer.size == source.size
        and pointer.heads == source.heads
        and pointer.blocks == source.blocks
    )


async def chunks(path: Path, expected: str) -> AsyncIterator[bytes]:
    checksum = sha256()

    with path.open("rb") as source:
        while data := source.read(CHUNK):
            checksum.update(data)
            yield data

    assert checksum.hexdigest() == expected, "Source inventory damaged"


async def upload(client: AsyncClient, source: Receipt, pointer: Checkpoint) -> None:
    directory = inventory_directory(pointer)

    for name, digest in (("heads", source.heads), ("blocks", source.blocks)):
        path = source.directory / name
        response = await client.put(
            f"{directory}/{name}",
            headers={"Content-Length": str(path.stat().st_size), "If-None-Match": "*"},
            content=chunks(path, digest),
        )
        response.raise_for_status()


def full_comparison(source: Receipt, baseline: Checkpoint) -> bool:
    comparison = source.comparison
    if (
        comparison is None
        or comparison.result != version_of(source)
        or comparison.previous.cut != baseline.cut
        or not matches_inventory(baseline, comparison.previous)
    ):
        raise InvalidCheckpoint("Missing matching inventory comparison")

    return comparison.full


def validate_update(
    current: Checkpoint, source: Receipt, baseline: Checkpoint | None
) -> None:
    if baseline is None and current.last_full_cut is not None:
        raise InvalidCheckpoint("Verified inventory requires comparison")

    if baseline is not None and (
        current.cut < baseline.cut or not same_generation(baseline, current)
    ):
        raise InvalidCheckpoint("Inventory generation changed")

    revision = current.layout_revision
    if source.size != current.size:
        revision += 1

    if source.layout_revision != revision:
        raise InvalidCheckpoint("Unexpected layout revision")


def is_published(current: Checkpoint, staged: Checkpoint) -> bool:
    if current.cut < staged.cut or not same_generation(current, staged):
        return False

    required = staged.last_full_cut
    return required is None or (
        current.last_full_cut is not None and current.last_full_cut >= required
    )


async def publish(
    client: AsyncClient,
    source: Receipt,
    checkpoint: str,
    *,
    initialize: bool = False,
    baseline: Checkpoint | None = None,
    writer_id: UUID | None = None,
) -> None:
    scope = inventory_scope(client, checkpoint)
    staged: Checkpoint | None = None

    if baseline is not None and (
        initialize or baseline.cut >= source.cut or baseline.scope != scope
    ):
        raise InvalidCheckpoint("Invalid inventory baseline")

    if baseline is not None:
        require_writer(baseline, writer_id)
    elif writer_id is not None:
        raise InvalidCheckpoint("Missing inventory baseline")

    full = baseline is not None and full_comparison(source, baseline)
    version = 2 if source.layout_revision else 1
    if writer_id is not None and baseline is not None:
        version = baseline.format_version

    for attempt in range(4):
        if initialize and attempt == 0:
            window = None
            last_full_cut = None
            headers = {"If-None-Match": "*"}
        else:
            current, response = await read_checkpoint(client, checkpoint)
            require_writer(current, writer_id)

            if staged is not None and is_published(current, staged):
                return

            assert source.cut >= current.cut, "Stale inventory"
            if source.cut == current.cut:
                assert matches_inventory(current, source), "Conflicting inventory"
                if full and current.last_full_cut != source.cut:
                    raise InvalidCheckpoint("Full verification not recorded")

                return

            validate_update(current, source, baseline)
            last_full_cut = source.cut if full else current.last_full_cut
            window = current.cleanup
            headers = match_checkpoint(response)

        epoch = window.open_epoch if window else 0
        if staged is None or staged.upload_epoch != epoch:
            staged = Checkpoint(
                generation=uuid4(),
                cut=source.cut,
                size=source.size,
                heads=source.heads,
                blocks=source.blocks,
                format_version=version,
                writer_id=writer_id,
                heartbeat_id=uuid4() if version == 4 else None,
                layout_revision=source.layout_revision,
                scope=scope,
                upload_epoch=epoch,
                cleanup=window,
                last_full_cut=last_full_cut,
            )
            validate_checkpoint(staged, scope)
            await upload(client, source, staged)
        else:
            staged = replace(staged, cleanup=window, last_full_cut=last_full_cut)
            validate_checkpoint(staged, scope)

        try:
            result = await client.put(
                checkpoint, content=encode_checkpoint(staged), headers=headers
            )
        except TransportError as error:
            failure = error
        else:
            if result.status_code not in (409, 412):
                result.raise_for_status()
                return

            failure = None

        if attempt == 3:
            latest, _ = await read_checkpoint(client, checkpoint)
            require_writer(latest, writer_id)
            if is_published(latest, staged):
                return

            raise InvalidCheckpoint("Unconfirmed publication") from failure


async def read_file(
    client: AsyncClient,
    key: str,
    expected: str,
    destination: Path | None,
    etag: str | None,
) -> str | None:
    headers = {"If-None-Match": etag} if etag and destination is None else {}

    async with client.stream("GET", key, headers=headers) as response:
        received = object_etag(response)
        if response.status_code == 304:
            if not headers or received != etag:
                raise InvalidCheckpoint("Unconfirmed inventory object")
            return etag

        response.raise_for_status()
        checksum = sha256()
        output = destination.open("wb") if destination else nullcontext()

        with output as target:
            async for chunk in response.aiter_bytes(CHUNK):
                checksum.update(chunk)
                if target is not None:
                    target.write(chunk)

        if checksum.hexdigest() != expected:
            raise AssertionError("Remote inventory damaged")

        return received


async def read_files(
    client: AsyncClient,
    pointer: Checkpoint,
    destination: Path | None = None,
    *,
    previous: VerifiedFiles | None = None,
) -> VerifiedFiles:
    directory = inventory_directory(pointer)
    if previous and not same_generation(previous.pointer, pointer):
        previous = None

    heads = await read_file(
        client,
        f"{directory}/heads",
        pointer.heads,
        destination / "heads" if destination else None,
        previous.heads_etag if previous else None,
    )
    blocks = await read_file(
        client,
        f"{directory}/blocks",
        pointer.blocks,
        destination / "blocks" if destination else None,
        previous.blocks_etag if previous else None,
    )
    return VerifiedFiles(pointer=pointer, heads_etag=heads, blocks_etag=blocks)


def local_receipt(pointer: Checkpoint, destination: Path) -> Receipt:
    return Receipt(
        directory=destination,
        cut=pointer.cut,
        size=pointer.size,
        heads=pointer.heads,
        blocks=pointer.blocks,
        layout_revision=pointer.layout_revision,
    )


async def restore_inventory(
    client: AsyncClient, checkpoint: str, destination: Path
) -> Receipt:
    pointer, _ = await read_checkpoint(client, checkpoint)
    assert not destination.exists()

    with TemporaryDirectory(dir=destination.parent) as temp:
        staging = Path(temp) / "inventory"
        staging.mkdir()

        await read_files(client, pointer, staging)
        staging.rename(destination)

    return local_receipt(pointer, destination)


def storage(endpoint: str) -> AsyncClient:
    return AsyncClient(
        base_url=endpoint + "/",
        headers={"Authorization": "AWS testing:testing"},
        trust_env=False,
    )


def inventory(directory: Path, version: int) -> Receipt:
    directory.mkdir()
    content = str(version).encode()
    for name in ("heads", "blocks"):
        (directory / name).write_bytes(content)

    digest = sha256(content).hexdigest()
    return Receipt(
        directory=directory,
        cut=Decimal(version),
        size=BLOCK,
        heads=digest,
        blocks=digest,
    )
