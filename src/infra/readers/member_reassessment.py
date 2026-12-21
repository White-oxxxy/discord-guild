from dataclasses import dataclass
from typing import override
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.readers.member_reassessment.reader import (
    MemberReassessmentReader,
)
from src.domain.event.member_reconciliation import MemberReassessmentOpenedDomainEvent
from src.domain.values.entity import EntityIdValue
from src.infra.db.models.event_store import DomainEventModel


@dataclass(
    slots=True,
    kw_only=True,
)
class SQLAlchemyMemberReassessmentReader(MemberReassessmentReader):
    _session: AsyncSession

    @override
    async def find_opening(self, event_id: UUID) -> EntityIdValue | None:
        identity = await self._session.scalar(
            select(DomainEventModel.aggregate_id).where(
                DomainEventModel.event_id == event_id,
                DomainEventModel.event_type
                == MemberReassessmentOpenedDomainEvent.event_name,
            )
        )

        return EntityIdValue(identity) if identity is not None else None
