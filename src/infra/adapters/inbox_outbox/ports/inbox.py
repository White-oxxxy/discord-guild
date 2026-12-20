from abc import ABC, abstractmethod
from dataclasses import dataclass
from uuid import UUID

from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


@dataclass
class Inbox(ABC):
    @abstractmethod
    async def add(
        self,
        event: BaseIntegrationEvent,
        *,
        subscription: InboxSubscription,
    ) -> None: ...

    @abstractmethod
    async def get_next_pending(
        self,
        *,
        subscription: InboxSubscription,
    ) -> BaseIntegrationEvent | None: ...

    @abstractmethod
    async def mark_as_processed(
        self,
        event_id: UUID,
        *,
        subscription: InboxSubscription,
    ) -> None: ...

    @abstractmethod
    async def mark_as_failed(
        self,
        event_id: UUID,
        *,
        subscription: InboxSubscription,
        retry_key: str | None = None,
    ) -> None: ...

    @abstractmethod
    async def requeue_waiting(
        self,
        retry_key: str,
        *,
        subscription: InboxSubscription,
    ) -> bool: ...

    @abstractmethod
    async def requeue_failed(
        self,
        event_id: UUID,
        *,
        subscription: InboxSubscription,
    ) -> bool: ...

    @abstractmethod
    async def to_processed(
        self,
        *,
        subscription: InboxSubscription,
    ) -> list[BaseIntegrationEvent]: ...
