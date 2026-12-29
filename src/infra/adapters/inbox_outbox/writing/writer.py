import json
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.config.settings import OutboxWriteSettings
from src.infra.adapters.inbox_outbox.exception.outbox import (
    OutboxPayloadTooLargeException,
)
from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import OutboxMessage
from src.infra.adapters.inbox_outbox.writing.statement import (
    batch_parameters,
    batch_statement,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.routing import KafkaEventRouter


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class OutboxBatchWriter:
    _settings: OutboxWriteSettings
    _router: KafkaEventRouter
    _events: OutboxEventMapper

    def _batches(
        self, events: tuple[BaseIntegrationEvent, ...]
    ) -> dict[str, list[list[OutboxMessage]]]:
        groups: dict[str, list[list[OutboxMessage]]] = {}
        sizes: dict[str, int] = {}
        limit = self._settings.max_payload_bytes

        for event in events:
            message = self._events.to_message(event)
            size = len(json.dumps(message.payload).encode())

            if size > limit:
                raise OutboxPayloadTooLargeException(
                    event_id=event.event_id, limit=limit
                )

            route = self._router.route(event)
            key = json.dumps(route, separators=(",", ":"))
            batches = groups.setdefault(key, [])
            current = sizes.get(key, 0)

            if (
                not batches
                or len(batches[-1]) >= self._settings.max_rows
                or current + size > limit
            ):
                batches.append([])
                current = 0

            batches[-1].append(message)
            sizes[key] = current + size

        return groups

    async def write(
        self, session: AsyncSession, events: tuple[BaseIntegrationEvent, ...]
    ) -> None:
        if not events:
            return

        groups = self._batches(events)
        await session.flush()

        for key in sorted(groups):
            for batch in groups[key]:
                await session.execute(
                    batch_statement(len(batch)), batch_parameters(key, batch)
                )
