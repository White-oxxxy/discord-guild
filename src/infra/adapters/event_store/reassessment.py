from dataclasses import dataclass
from itertools import batched

from sqlalchemy import String, Uuid, column, select, values
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    MemberRoleRetractedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.event.member_evidence import MemberEvidenceInvalidatedDomainEvent
from src.infra.adapters.event_store.notifications import insert_jobs
from src.infra.db.models.member_reassessment import MemberReassessmentJobModel
from src.infra.db.models.member_reconciliation import (
    MemberReconciliationDependencyModel,
)


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberReassessmentQueue:
    _session: AsyncSession

    async def enqueue(self, events: list[DomainEvent]) -> None:
        triggers = []

        for event in events:
            if isinstance(event, MemberEvidenceInvalidatedDomainEvent):
                key = event.key
                period = None

            elif isinstance(
                event, (MemberRoleRetractedDomainEvent, MembershipRetractedDomainEvent)
            ):
                key = event.observation.key
                period = event.membership_id

            else:
                continue

            triggers.append((event.id, key.guild_id.value, key.user_id.value, period))

        dependency = MemberReconciliationDependencyModel
        job = MemberReassessmentJobModel

        for batch in batched(triggers, 500):
            causes = values(
                column("trigger_event_id", Uuid),
                column("guild_id", String),
                column("user_id", String),
                column("membership_id", Uuid),
                name="causes",
            ).data(list(batch))

            candidates = select(
                dependency.result_event_id, causes.c.trigger_event_id
            ).join_from(
                causes,
                dependency,
                (dependency.guild_id == causes.c.guild_id)
                & (dependency.user_id == causes.c.user_id)
                & (
                    causes.c.membership_id.is_(None)
                    | (dependency.membership_id == causes.c.membership_id)
                ),
            )
            statement = (
                insert(job)
                .from_select([job.result_event_id, job.trigger_event_id], candidates)
                .on_conflict_do_nothing(
                    index_elements=[job.result_event_id, job.trigger_event_id]
                )
            )

            await insert_jobs(self._session, statement, "reassessment")
