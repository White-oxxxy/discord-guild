from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from uuid import UUID

from src.infra.adapters.inbox_outbox.candidates.models import InboxCandidate
from src.infra.adapters.inbox_outbox.message import DeferralOutcome, InboxSubscription
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


@dataclass
class Inbox(ABC):
    first_candidate: InboxCandidate | None = field(default=None, init=False)
    under_barrier: bool = field(default=False, init=False)

    @abstractmethod
    async def add(
        self,
        event: BaseIntegrationEvent,
        *,
        subscription: InboxSubscription,
    ) -> None: ...

    @abstractmethod
    async def add_if_new(
        self,
        event: BaseIntegrationEvent,
        *,
        subscription: InboxSubscription,
    ) -> bool: ...

    @abstractmethod
    async def get_next_pending(
        self,
        *,
        subscription: InboxSubscription,
    ) -> BaseIntegrationEvent | None: ...

    @abstractmethod
    async def try_first(
        self,
        *,
        subscription: InboxSubscription,
    ) -> BaseIntegrationEvent | InboxCandidate | None: ...

    @abstractmethod
    async def claim(
        self, candidate: InboxCandidate, *, timeout_ms: int | None = None
    ) -> BaseIntegrationEvent | None: ...

    @property
    @abstractmethod
    def has_selection(self) -> bool: ...

    @abstractmethod
    def reset_selection(self) -> None: ...

    @abstractmethod
    async def defer_selected(
        self, *, delay_ms: int, error_code: str, count_failure: bool = True
    ) -> DeferralOutcome: ...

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
