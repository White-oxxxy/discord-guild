from dataclasses import dataclass
from itertools import batched

from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.base import DomainEvent
from src.domain.event.member import MembershipCorrectedDomainEvent
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
)
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.values.member.base import MemberKey
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_reconciliation import (
    MemberReconciliationDependencyModel,
)


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberReconciliationProjection:
    _session: AsyncSession
    _events: DomainEventModelMapper

    async def apply(self, events: list[DomainEvent]) -> None:
        accepted = {
            event.id: event
            for event in events
            if isinstance(event, MemberReconciliationAcceptedDomainEvent)
        }

        if not accepted:
            return

        rows = []

        for event in events:
            if not isinstance(event, MembershipCorrectedDomainEvent):
                continue

            if event.fact_id != event.membership_id:
                continue

            result = accepted.get(event.observation.observation_id)

            if result is None:
                continue

            if result.key != event.observation.key:
                raise CorruptedStreamException()

            if (
                result.member_version is not None
                and event.aggregate_version != result.member_version.bump()
            ):
                raise CorruptedStreamException()

            rows.append(
                {
                    "guild_id": result.key.guild_id.value,
                    "user_id": result.key.user_id.value,
                    "membership_id": event.membership_id,
                    "result_event_id": result.id,
                    "decision_id": result.decision_id,
                    "time_event_id": event.id,
                }
            )

        for batch in batched(rows, 500):
            await self._session.execute(
                insert(MemberReconciliationDependencyModel), list(batch)
            )

    async def rebuild(self, key: MemberKey, store: EventStore) -> None:
        member = await store.find_stream(
            StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER,
                guild_id=key.guild_id.value,
                entity_id=key.user_id.value,
            )
        )
        history = await store.load(member) if member is not None else []
        corrections = [
            event
            for event in history
            if isinstance(event, MembershipCorrectedDomainEvent)
            and event.fact_id == event.membership_id
        ]
        dependency = MemberReconciliationDependencyModel
        await self._session.execute(
            delete(dependency).where(
                dependency.guild_id == key.guild_id.value,
                dependency.user_id == key.user_id.value,
            )
        )

        for batch in batched(corrections, 500):
            identities = [event.observation.observation_id for event in batch]
            rows = await self._session.scalars(
                select(DomainEventModel).where(
                    DomainEventModel.event_id.in_(identities),
                    DomainEventModel.event_type
                    == MemberReconciliationAcceptedDomainEvent.event_name,
                )
            )
            await self.apply([*batch, *(self._events.from_orm(row) for row in rows)])
