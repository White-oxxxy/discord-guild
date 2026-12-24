from uuid import UUID

from msgspec import (
    Struct,
    field,
)

from src.domain.uuid7 import uuid7_native
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


class Message(
    Struct,
    frozen=True,
    kw_only=True,
):
    id: UUID = field(default_factory=uuid7_native)
    body: bytes | BaseIntegrationEvent
    partition: int | None = None
    timestamp_ms: int | None = None
    headers: dict[str, str] | None = None
