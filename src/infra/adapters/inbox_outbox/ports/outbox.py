from abc import ABC, abstractmethod
from dataclasses import dataclass
from uuid import UUID

from src.domain.event.base import DomainEvent
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


@dataclass
class Outbox(ABC):
    @abstractmethod
    async def add(self, event: DomainEvent | BaseIntegrationEvent) -> None: ...

    @abstractmethod
    async def add_many(self, events: tuple[BaseIntegrationEvent, ...]) -> None: ...

    @abstractmethod
    async def get_next_pending(
        self, *, excluded_types: tuple[str, ...] = ()
    ) -> BaseIntegrationEvent | None: ...

    @abstractmethod
    async def mark_as_published(self, event_id: UUID) -> None: ...

    @abstractmethod
    async def mark_as_failed(self, event_id: UUID) -> None: ...

    @abstractmethod
    async def to_publish(self) -> list[BaseIntegrationEvent]: ...
