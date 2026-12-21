from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.member import (
    MemberRoleRetractedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.event.member_evidence import MemberEvidenceInvalidatedDomainEvent
from src.infra.db.models.member_reconciliation import (
    MemberReconciliationDependencyModel,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReconciliationCandidate:
    decision_id: UUID
    result_event_id: UUID


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberReconciliationDependencyReader:
    _session: AsyncSession

    async def candidates(
        self,
        trigger: MemberEvidenceInvalidatedDomainEvent
        | MemberRoleRetractedDomainEvent
        | MembershipRetractedDomainEvent,
    ) -> list[ReconciliationCandidate]:
        dependency = MemberReconciliationDependencyModel
        statement = select(dependency.decision_id, dependency.result_event_id)

        if isinstance(trigger, MemberEvidenceInvalidatedDomainEvent):
            key = trigger.key
        else:
            key = trigger.observation.key
            statement = statement.where(
                dependency.membership_id == trigger.membership_id
            )

        rows = await self._session.execute(
            statement.where(
                dependency.guild_id == key.guild_id.value,
                dependency.user_id == key.user_id.value,
            ).order_by(dependency.result_event_id)
        )

        return [
            ReconciliationCandidate(decision_id=decision, result_event_id=result)
            for decision, result in rows
        ]
