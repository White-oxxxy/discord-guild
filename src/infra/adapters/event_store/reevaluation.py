from dataclasses import dataclass
from itertools import batched

from sqlalchemy import String, Uuid, column, select, values
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberOpeningDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleRemovedDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.event.member_reconciliation import MemberReassessmentOpenedDomainEvent
from src.infra.adapters.event_store.notifications import insert_jobs
from src.infra.db.models.member_reassessment import MemberReevaluationJobModel
from src.infra.db.models.member_reconciliation import MemberOpenReconciliationModel


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberReevaluationQueue:
    _session: AsyncSession

    async def enqueue(self, events: list[DomainEvent]) -> None:
        triggers = []

        for event in events:
            period = None
            opening = None

            match event:
                case MemberReassessmentOpenedDomainEvent():
                    key = event.key
                    opening = event.id
                    period = event.proposal.fact_id

                case (
                    MemberJoinTimeObservedDomainEvent()
                    | MemberEvidenceInvalidatedDomainEvent()
                ):
                    key = event.key

                case MemberPresenceConfirmedDomainEvent():
                    key = event.key
                    period = event.membership_id

                case (
                    GuildMemberOpeningDomainEvent()
                    | MemberRoleAssignedDomainEvent()
                    | MemberRoleDiscoveredDomainEvent()
                    | MemberRoleRemovedDomainEvent()
                    | MemberRoleRetractedDomainEvent()
                    | MembershipRetractedDomainEvent()
                ):
                    key = event.observation.key
                    period = event.membership_id

                case _:
                    continue

            triggers.append(
                (event.id, key.guild_id.value, key.user_id.value, period, opening)
            )

        review = MemberOpenReconciliationModel
        job = MemberReevaluationJobModel

        for batch in batched(triggers, 500):
            causes = values(
                column("trigger_event_id", Uuid),
                column("guild_id", String),
                column("user_id", String),
                column("membership_id", Uuid),
                column("opening_event_id", Uuid),
                name="causes",
            ).data(list(batch))

            candidates = select(
                review.opening_event_id, causes.c.trigger_event_id
            ).join_from(
                causes,
                review,
                (review.guild_id == causes.c.guild_id)
                & (review.user_id == causes.c.user_id)
                & (
                    causes.c.membership_id.is_(None)
                    | (review.membership_id == causes.c.membership_id)
                )
                & (
                    causes.c.opening_event_id.is_(None)
                    | (review.opening_event_id == causes.c.opening_event_id)
                ),
            )
            statement = (
                insert(job)
                .from_select([job.opening_event_id, job.trigger_event_id], candidates)
                .on_conflict_do_nothing(
                    index_elements=[job.opening_event_id, job.trigger_event_id]
                )
            )

            await insert_jobs(self._session, statement, "reevaluation")
