from abc import ABC, abstractmethod
from datetime import datetime
from uuid import UUID

from src.infra.adapters.inbox_outbox.quarantine import (
    KafkaRecord,
    ProcessingBarrier,
    QuarantineEntry,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


class Quarantine(ABC):
    @abstractmethod
    async def register(
        self,
        record: KafkaRecord,
        *,
        error_code: str,
        barriers: tuple[ProcessingBarrier, ...],
        next_attempt_at: datetime | None = None,
    ) -> QuarantineEntry: ...

    @abstractmethod
    async def get(self, identity: UUID) -> QuarantineEntry | None: ...

    @abstractmethod
    async def retry_failed(
        self, entry: QuarantineEntry, *, next_attempt_at: datetime | None
    ) -> None: ...

    @abstractmethod
    async def resume(
        self, entry: QuarantineEntry, *, next_attempt_at: datetime
    ) -> None: ...

    @abstractmethod
    async def admit(
        self, entry: QuarantineEntry, *, event: BaseIntegrationEvent
    ) -> None: ...
