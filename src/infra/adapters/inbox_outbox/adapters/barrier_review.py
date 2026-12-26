from dataclasses import dataclass
from typing import override
from uuid import UUID

from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.inbox_outbox.ports.review import BarrierReviewReader
from src.infra.adapters.inbox_outbox.review.inspector import BarrierInspector
from src.infra.adapters.inbox_outbox.review.types import BarrierReview
from src.infra.db.session import ReadSession


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SQLAlchemyBarrierReviewReader(BarrierReviewReader):
    _sessions: async_sessionmaker[ReadSession]
    _inspector: BarrierInspector

    @override
    async def get(self, barrier_id: UUID) -> BarrierReview | None:
        async with self._sessions.begin() as session:
            return await self._inspector.inspect(session, barrier_id)
