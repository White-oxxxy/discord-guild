from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from uuid import UUID

from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierCursor,
    BarrierPage,
    BarrierReleaseOutcome,
    CoverageBarrierCandidate,
    KafkaRecord,
    ProcessingBarrier,
    QuarantineCandidate,
    QuarantineCursor,
    QuarantineDecision,
    QuarantineEntry,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)


class QuarantineReader(ABC):
    @abstractmethod
    async def read_next(
        self, *, cursor: QuarantineCursor | None
    ) -> QuarantineCandidate | None: ...


class BarrierPageReader(ABC):
    @abstractmethod
    async def read_page(
        self, *, cursor: BarrierCursor | None, size: int
    ) -> BarrierPage: ...


class CoverageBarrierRelease(ABC):
    @abstractmethod
    async def release(
        self, candidate: CoverageBarrierCandidate
    ) -> BarrierReleaseOutcome: ...


class Quarantine(ABC):
    @abstractmethod
    async def register(
        self,
        record: KafkaRecord,
        *,
        error_code: str,
        barriers: tuple[ProcessingBarrier, ...],
        next_attempt_at: datetime | None = None,
        retry_after: timedelta | None = None,
    ) -> QuarantineEntry: ...

    @abstractmethod
    async def find(self, record: KafkaRecord) -> QuarantineEntry | None: ...

    @abstractmethod
    async def get(self, identity: UUID) -> QuarantineEntry | None: ...

    @abstractmethod
    async def retry_failed(
        self,
        entry: QuarantineEntry,
        *,
        next_attempt_at: datetime | None = None,
        retry_after: timedelta | None = None,
    ) -> None: ...

    @abstractmethod
    async def resume(
        self, entry: QuarantineEntry, *, next_attempt_at: datetime
    ) -> None: ...

    @abstractmethod
    async def admit(
        self, entry: QuarantineEntry, *, event: BaseIntegrationEvent
    ) -> None: ...

    @abstractmethod
    async def confirm_admission(
        self,
        record: KafkaRecord,
        *,
        expected: QuarantineEntry | None,
        event: BaseIntegrationEvent,
    ) -> None: ...

    @abstractmethod
    async def release_coverage(
        self, event: CollectionCoverageChangedIntegrationEvent
    ) -> None: ...

    @abstractmethod
    async def release_applied(
        self,
        entry: QuarantineDecision,
        *,
        guild_id: str,
        expected_command_id: UUID | None = None,
    ) -> BarrierReleaseOutcome: ...
