from dataclasses import replace
from uuid import UUID, uuid4

from httpx2 import AsyncClient, TransportError

from tests.factories.inventory_checkpoint import (
    Checkpoint,
    InvalidCheckpoint,
    InventoryOwnershipLost,
    encode_checkpoint,
    inventory_scope,
    match_checkpoint,
    read_checkpoint,
    require_writer,
    validate_checkpoint,
)


async def assign_writer(
    client: AsyncClient,
    checkpoint: str,
    *,
    previous: UUID | None,
    coordinated: bool = False,
) -> Checkpoint:
    return await _update_ownership(
        client,
        checkpoint,
        previous=previous,
        writer_id=uuid4(),
        heartbeat_id=uuid4() if coordinated else None,
    )


async def renew_writer(
    client: AsyncClient, checkpoint: str, writer_id: UUID
) -> Checkpoint:
    return await _update_ownership(
        client,
        checkpoint,
        previous=writer_id,
        writer_id=writer_id,
        heartbeat_id=uuid4(),
    )


async def take_over(
    client: AsyncClient, checkpoint: str, observed: Checkpoint
) -> Checkpoint:
    if observed.format_version != 4:
        raise InvalidCheckpoint("Coordinated inventory required")

    return await _update_ownership(
        client,
        checkpoint,
        previous=observed.writer_id,
        writer_id=uuid4(),
        heartbeat_id=uuid4(),
        observed=observed,
    )


async def _update_ownership(
    client: AsyncClient,
    checkpoint: str,
    *,
    previous: UUID | None,
    writer_id: UUID,
    heartbeat_id: UUID | None,
    observed: Checkpoint | None = None,
) -> Checkpoint:
    current, response = await read_checkpoint(client, checkpoint)
    if current.scope is None:
        raise InvalidCheckpoint("Legacy inventory")

    scope = inventory_scope(client, checkpoint)
    failure: TransportError | None = None

    for _ in range(4):
        require_writer(current, previous)
        if current.format_version == 4 and heartbeat_id is None:
            raise InvalidCheckpoint("Inventory coordination cannot be disabled")

        if previous == writer_id and current.format_version != 4:
            raise InvalidCheckpoint("Coordinated inventory required")

        if observed is not None and current != replace(
            observed, cleanup=current.cleanup
        ):
            raise InventoryOwnershipLost("Inventory writer made progress")

        updated = replace(
            current,
            format_version=4 if heartbeat_id else 3,
            writer_id=writer_id,
            heartbeat_id=heartbeat_id,
        )
        validate_checkpoint(updated, scope)

        try:
            result = await client.put(
                checkpoint,
                content=encode_checkpoint(updated),
                headers=match_checkpoint(response),
            )
        except TransportError as error:
            failure = error
        else:
            if result.status_code not in (409, 412):
                result.raise_for_status()
                return updated

            failure = None

        current, response = await read_checkpoint(client, checkpoint)
        if current.writer_id == writer_id and current.heartbeat_id == heartbeat_id:
            return current

    require_writer(current, previous)
    raise InvalidCheckpoint("Inventory assignment retries exhausted") from failure
