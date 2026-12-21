from src.application.command.member.review.exception import (
    MemberReviewConflictException,
)
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.base import DomainEvent
from src.domain.event.member import GuildMemberFactDomainEvent
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
)
from src.domain.event_store.base import StreamAppend
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.values.member.base import Delivery, MemberObservation, Source
from src.domain.values.member.reconciliation import (
    MemberRevisionProposal,
    RevisionAction,
)


class MemberReviewRevisionFactory:
    @staticmethod
    def from_decision(
        result: MemberReconciliationAcceptedDomainEvent,
        proposal: MemberRevisionProposal,
        target: GuildMemberFactDomainEvent,
        history: list[DomainEvent],
    ) -> StreamAppend:
        if proposal.occurred_at is None:
            raise MemberReviewConflictException()

        observation = MemberObservation(
            key=result.key,
            observation_id=result.id,
            observed_at=result.decided_at,
            position=target.observation.position,
            source=Source.RECONCILIATION,
            delivery=Delivery.IMPORT,
        )
        create = (
            MemberRevisionFactory.complete_role_endings
            if proposal.action is RevisionAction.COMPLETE_ROLE_ENDINGS
            else MemberRevisionFactory.corrections
        )
        revisions = create(
            history, target.id, observation, occurred_at=proposal.occurred_at
        )

        if not revisions:
            raise MemberReviewConflictException()

        member = GuildMemberAggregate.rehydrate(history)

        for revision in revisions:
            member.observe(revision)

        return StreamAppend(
            events=member.pull_events(),
            expected_version=member.loaded_version,
        )
