from dataclasses import dataclass
from itertools import batched

from sqlalchemy import delete, select, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from src.domain.event.base import DomainEvent
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationFinishedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
    MemberReconciliationUnchangedDomainEvent,
)
from src.domain.values.member.base import MemberKey
from src.domain.values.member.reconciliation import RevisionAction
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_reconciliation import MemberOpenReconciliationModel


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberOpenReconciliationProjection:
    _session: AsyncSession
    _events: DomainEventModelMapper

    async def apply(self, events: list[DomainEvent]) -> None:
        model = MemberOpenReconciliationModel
        closed = {
            (event.key.guild_id.value, event.decision_id)
            for event in events
            if isinstance(event, MemberReconciliationFinishedDomainEvent)
        }

        for batch in batched(closed, 500):
            await self._session.execute(
                delete(model).where(
                    tuple_(model.guild_id, model.decision_id).in_(batch)
                )
            )

        opened = [
            {
                "guild_id": event.key.guild_id.value,
                "user_id": event.key.user_id.value,
                "membership_id": event.proposal.fact_id,
                "decision_id": event.decision_id,
                "opening_event_id": event.id,
            }
            for event in events
            if isinstance(event, MemberReassessmentOpenedDomainEvent)
            and event.proposal.action is RevisionAction.CORRECT
            and (event.key.guild_id.value, event.decision_id) not in closed
        ]

        for rows in batched(opened, 500):
            await self._session.execute(insert(model), list(rows))

    async def rebuild(self, key: MemberKey) -> None:
        model = MemberOpenReconciliationModel
        await self._session.execute(
            delete(model).where(
                model.guild_id == key.guild_id.value,
                model.user_id == key.user_id.value,
            )
        )

        opened = DomainEventModel
        finished = aliased(DomainEventModel)
        closed = select(finished.event_id).where(
            finished.aggregate_id == opened.aggregate_id,
            finished.event_type.in_(
                (
                    MemberReconciliationAcceptedDomainEvent.event_name,
                    MemberReconciliationRejectedDomainEvent.event_name,
                    MemberReconciliationUnchangedDomainEvent.event_name,
                )
            ),
        )
        rows = await self._session.scalars(
            select(opened).where(
                opened.event_type == MemberReassessmentOpenedDomainEvent.event_name,
                opened.payload["key"]["guild_id"].astext == key.guild_id.value,
                opened.payload["key"]["user_id"].astext == key.user_id.value,
                ~closed.exists(),
            )
        )

        for batch in batched(rows, 500):
            await self.apply([self._events.from_orm(row) for row in batch])
