from abc import ABC, abstractmethod
from uuid import UUID

from src.infra.adapters.inbox_outbox.review.types import (
    BarrierReview,
)


class BarrierReviewReader(ABC):
    @abstractmethod
    async def get(self, barrier_id: UUID) -> BarrierReview | None: ...
