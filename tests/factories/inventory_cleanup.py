from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from enum import StrEnum
from uuid import UUID
from xml.etree import ElementTree

from httpx2 import AsyncClient, Response

from tests.factories.inventory_checkpoint import (
    Checkpoint,
    CleanupWindow,
    InvalidCheckpoint,
    encode_checkpoint,
    inventory_prefix,
    inventory_scope,
    match_checkpoint,
    read_checkpoint,
    validate_checkpoint,
)
from tests.factories.s3_inventory import read_files


class CleanupStatus(StrEnum):
    SEALED = "sealed"
    WAITING = "waiting"
    CONFLICT = "conflict"
    COMPLETED = "completed"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CleanupResult:
    status: CleanupStatus
    deleted: int = 0


def eligible(key: str, prefix: str, window: CleanupWindow) -> bool:
    if not key.startswith(prefix):
        return False

    parts = key.removeprefix(prefix).split("/")
    if len(parts) != 3:
        return False

    epoch, generation, name = parts
    if name not in ("heads", "blocks") or len(epoch) != 20:
        return False

    if not epoch.isascii() or not epoch.isdigit() or int(epoch) >= window.open_epoch:
        return False

    try:
        identity = UUID(generation)
    except ValueError:
        return False

    return str(identity) == generation and identity != window.protected


async def candidates(
    client: AsyncClient, scope: str, window: CleanupWindow, page_size: int
) -> AsyncIterator[tuple[str, str]]:
    prefix = inventory_prefix(scope)
    end = f"{prefix}{window.open_epoch:020d}/"
    params = {"list-type": "2", "prefix": prefix, "max-keys": str(page_size)}

    while True:
        response = await client.get("", params=params)
        response.raise_for_status()
        page = ElementTree.fromstring(response.content)

        for item in page.findall("{*}Contents"):
            key = item.findtext("{*}Key")
            assert key is not None
            if key >= end:
                return

            if eligible(key, prefix, window):
                etag = item.findtext("{*}ETag")
                assert etag
                yield key, etag

        if page.findtext("{*}IsTruncated") == "false":
            return

        last = page.findtext("{*}Contents[last()]/{*}Key")
        assert last and last > params.get("start-after", "")
        params["start-after"] = last


def server_time(response: Response) -> datetime:
    value = parsedate_to_datetime(response.headers["date"])
    if value.tzinfo is None:
        raise InvalidCheckpoint("Missing server timezone")

    return value


async def update_window(
    client: AsyncClient,
    checkpoint: str,
    pointer: Checkpoint,
    response: Response,
    window: CleanupWindow,
) -> bool:
    updated = replace(pointer, cleanup=window)
    validate_checkpoint(updated, inventory_scope(client, checkpoint))

    result = await client.put(
        checkpoint,
        headers=match_checkpoint(response),
        content=encode_checkpoint(updated),
    )
    if result.status_code in (409, 412):
        return False

    result.raise_for_status()
    return True


async def collect_inventory(
    client: AsyncClient,
    checkpoint: str,
    *,
    grace: timedelta,
    page_size: int = 100,
) -> CleanupResult:
    if grace <= timedelta() or not 1 <= page_size <= 1000:
        raise InvalidCheckpoint("Invalid cleanup limits")

    pointer, response = await read_checkpoint(client, checkpoint)
    if pointer.scope is None:
        raise InvalidCheckpoint("Legacy inventory")

    window = pointer.cleanup
    deleted = 0
    status = CleanupStatus.SEALED

    if window is not None and window.delete_after is not None:
        if server_time(response) <= window.delete_after:
            return CleanupResult(status=CleanupStatus.WAITING)

        async for key, etag in candidates(client, pointer.scope, window, page_size):
            if deleted == 0:
                await read_files(client, pointer)

            result = await client.delete(key, headers={"If-Match": etag})
            result.raise_for_status()
            deleted += 1

        pointer, response = await read_checkpoint(client, checkpoint)
        if pointer.cleanup != window:
            return CleanupResult(status=CleanupStatus.CONFLICT, deleted=deleted)

        status = CleanupStatus.COMPLETED

    if window is None or window.delete_after is not None:
        window = CleanupWindow(
            open_epoch=window.open_epoch + 1 if window else 1,
            protected=pointer.generation,
        )
        if not await update_window(client, checkpoint, pointer, response, window):
            return CleanupResult(status=CleanupStatus.CONFLICT, deleted=deleted)

        pointer, response = await read_checkpoint(client, checkpoint)
        if pointer.cleanup != window:
            return CleanupResult(status=CleanupStatus.CONFLICT, deleted=deleted)

    timed = replace(window, delete_after=server_time(response) + grace)
    if not await update_window(client, checkpoint, pointer, response, timed):
        return CleanupResult(status=CleanupStatus.CONFLICT, deleted=deleted)

    return CleanupResult(status=status, deleted=deleted)
