from abc import ABC, abstractmethod
from uuid import UUID

from src.infra.adapters.inbox_outbox.review.types import (
    BarrierResolutionOutcome,
    BarrierReview,
    BarrierReviewAccess,
    ConfirmBarrierReview,
)


class BarrierReviewReader(ABC):
    @abstractmethod
    async def get(self, barrier_id: UUID) -> BarrierReview | None: ...


class BarrierReviewAuthorizer(ABC):
    @abstractmethod
    async def authorize(
        self, request: ConfirmBarrierReview
    ) -> BarrierReviewAccess | None: ...


class BarrierResolution(ABC):
    @abstractmethod
    async def confirm(
        self, request: ConfirmBarrierReview
    ) -> BarrierResolutionOutcome: ...
