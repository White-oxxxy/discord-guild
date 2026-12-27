import re
from dataclasses import asdict, dataclass, replace
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from urllib.parse import urlsplit
from uuid import UUID

from httpx2 import AsyncClient, Response
from msgspec import json

from tests.factories.stable_blocks import BLOCK


class InvalidCheckpoint(Exception):
    pass


class InventoryOwnershipLost(InvalidCheckpoint):
    pass


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CleanupWindow:
    open_epoch: int
    protected: UUID
    delete_after: datetime | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Checkpoint:
    generation: UUID
    cut: Decimal
    size: int
    heads: str
    blocks: str
    format_version: int = 1
    layout_revision: int = 0
    scope: str | None = None
    upload_epoch: int = 0
    cleanup: CleanupWindow | None = None
    last_full_cut: Decimal | None = None
    writer_id: UUID | None = None
    heartbeat_id: UUID | None = None


def encode_checkpoint(pointer: Checkpoint) -> bytes:
    data = asdict(pointer)
    if pointer.last_full_cut is None:
        del data["last_full_cut"]

    if pointer.writer_id is None:
        del data["writer_id"]

    if pointer.heartbeat_id is None:
        del data["heartbeat_id"]

    return json.encode(data)


def inventory_scope(client: AsyncClient, checkpoint: str) -> str:
    paths = (client.base_url.path, urlsplit(checkpoint).path)
    return sha256(json.encode(paths)).hexdigest()


def inventory_prefix(scope: str) -> str:
    return f"inventory/v1/{scope}/"


def inventory_directory(pointer: Checkpoint) -> str:
    if pointer.scope is None:
        return f"inventory/{pointer.generation}"

    return f"{inventory_prefix(pointer.scope)}{pointer.upload_epoch:020d}/{pointer.generation}"


def same_generation(first: Checkpoint, second: Checkpoint) -> bool:
    aligned = replace(
        first,
        cut=second.cut,
        cleanup=second.cleanup,
        last_full_cut=second.last_full_cut,
        heartbeat_id=second.heartbeat_id,
    )
    return aligned == second


def require_writer(pointer: Checkpoint, writer_id: UUID | None) -> None:
    if pointer.writer_id != writer_id:
        raise InventoryOwnershipLost("Inventory writer changed")


def object_etag(response: Response) -> str | None:
    value = response.headers.get("etag")
    if value and re.fullmatch(r'"[!#-~]+"', value):
        return value

    return None


def match_checkpoint(response: Response) -> dict[str, str]:
    etag = object_etag(response)
    if etag is None:
        raise InvalidCheckpoint("Missing strong checkpoint ETag")

    return {"If-Match": etag}


async def read_checkpoint(
    client: AsyncClient, checkpoint: str
) -> tuple[Checkpoint, Response]:
    response = await client.get(checkpoint)
    response.raise_for_status()
    pointer = json.decode(response.content, type=Checkpoint)
    validate_checkpoint(pointer, inventory_scope(client, checkpoint))

    return pointer, response


def valid_cut(cut: Decimal) -> bool:
    if not cut.is_finite() or not 1 <= cut < 2**63:
        return False

    exponent = cut.as_tuple().exponent
    return isinstance(exponent, int) and exponent >= -10


def validate_checkpoint(pointer: Checkpoint, scope: str) -> None:
    if type(pointer.size) is not int or pointer.size <= 0:
        raise InvalidCheckpoint("Invalid block size")

    if type(pointer.layout_revision) is not int:
        raise InvalidCheckpoint("Invalid layout revision")

    if pointer.format_version not in (1, 2, 3, 4):
        raise InvalidCheckpoint("Unsupported checkpoint format")

    if pointer.format_version in (3, 4):
        if not isinstance(pointer.writer_id, UUID) or not pointer.writer_id.int:
            raise InvalidCheckpoint("Missing inventory writer")
    elif pointer.writer_id is not None:
        raise InvalidCheckpoint("Unexpected inventory writer")

    if pointer.format_version == 4:
        heartbeat = pointer.heartbeat_id
        if (
            not isinstance(heartbeat, UUID)
            or not heartbeat.int
            or heartbeat == pointer.writer_id
        ):
            raise InvalidCheckpoint("Invalid inventory heartbeat")
    elif pointer.heartbeat_id is not None:
        raise InvalidCheckpoint("Unexpected inventory heartbeat")

    if pointer.format_version != 1 and pointer.scope is None:
        raise InvalidCheckpoint("Missing inventory scope")

    if pointer.layout_revision == 0:
        if pointer.size != BLOCK or pointer.format_version == 2:
            raise InvalidCheckpoint("Incompatible inventory")
    elif pointer.layout_revision < 0 or pointer.format_version == 1:
        raise InvalidCheckpoint("Invalid layout revision")

    if not valid_cut(pointer.cut):
        raise InvalidCheckpoint("Incompatible inventory")

    full = pointer.last_full_cut
    if full is not None and (
        pointer.scope is None or not valid_cut(full) or full > pointer.cut
    ):
        raise InvalidCheckpoint("Invalid full verification cut")

    for digest in (pointer.heads, pointer.blocks):
        if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise InvalidCheckpoint("Invalid inventory checksum")

    if pointer.scope not in (None, scope):
        raise InvalidCheckpoint("Unexpected inventory scope")

    window = pointer.cleanup
    if window is None:
        if pointer.upload_epoch != 0:
            raise InvalidCheckpoint("Missing cleanup window")
        return

    if pointer.scope is None or not 1 <= window.open_epoch < 10**20:
        raise InvalidCheckpoint("Invalid cleanup window")

    if not 0 <= pointer.upload_epoch <= window.open_epoch:
        raise InvalidCheckpoint("Invalid upload epoch")

    if (
        pointer.upload_epoch < window.open_epoch
        and pointer.generation != window.protected
    ):
        raise InvalidCheckpoint("Current inventory is not protected")

    if window.delete_after is not None and window.delete_after.tzinfo is None:
        raise InvalidCheckpoint("Missing cleanup timezone")
