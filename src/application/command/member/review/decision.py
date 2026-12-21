from dataclasses import dataclass

from src.application.command.member.finish_member_reconciliation.command import (
    FinishMemberReconciliationCommand,
)
from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.command.member.reevaluate_member_reconciliation.command import (
    ReevaluateMemberReconciliationCommand,
)
from src.application.command.member.review.base import MemberReviewHandler
from src.application.command.member.review.exception import (
    MemberReviewConflictException,
)
from src.application.command.member.review.factory import MemberReviewRevisionFactory
from src.application.ports.event_bus import EventBus
from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    MemberReconciliationAggregateException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationFinishedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
)
from src.domain.event_store.base import MEMBER_HISTORY, StreamAppend
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.factories.member_reconciliation import MemberReconciliationEventFactory
from src.domain.values.aggregate import AggregateVersion


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberDecisionHandler[
    T: FinishMemberReconciliationCommand | ReevaluateMemberReconciliationCommand
](MemberReviewHandler[T]):
    _factory: MemberReconciliationEventFactory
    _event_bus: EventBus

    async def _decide(self, command: T) -> bool:
        events = await self._load_review_history(command)

        if not events or not isinstance(
            events[0], MemberReconciliationOpenedDomainEvent
        ):
            raise MemberReviewConflictException()

        last = events[-1]

        if isinstance(command, FinishMemberReconciliationCommand) and isinstance(
            last, MemberReconciliationFinishedDomainEvent
        ):
            self._validator.validate_repeat(command, last)
            return False

        proposal = events[0].proposal
        history, target, evidence = await self._load_sources(command, proposal)
        versions = self._source_versions(command, history, evidence)
        loaded = AggregateVersion(len(events))

        if evidence is None:
            evidence = MemberEvidenceAggregate(
                id=MemberEvidenceAggregate.new_stream_id()
            )

        try:
            changes = self._evaluate(command, events, history, evidence)
            revision = None

            if changes and isinstance(
                changes[-1], MemberReconciliationAcceptedDomainEvent
            ):
                revision = MemberReviewRevisionFactory.from_decision(
                    changes[-1], proposal, target, history
                )
        except (
            MemberReconciliationAggregateException,
            InvalidFactRevisionException,
        ) as error:
            raise MemberReviewConflictException() from error

        if not changes:
            versions[self._key(command)] = loaded
            await self._event_store.save_batch([], expected_versions=versions)
            return False

        review = StreamAppend(events=changes, expected_version=loaded)

        if revision is None:
            entries = await self._event_store.save_batch(
                [review], expected_versions=versions
            )

            if entries:
                raise CorruptedStreamException()

            return True

        versions.pop(self._member_key(command))
        entries = await self._event_store.save_batch(
            [revision, review],
            expected_versions=versions,
            observation_id=changes[-1].id,
        )
        journal = [entry for entry in entries if entry.sequence_name == MEMBER_HISTORY]

        if [entry.event.id for entry in journal] != [
            event.id for event in revision.events
        ]:
            raise CorruptedStreamException()

        publications = MemberHistoryFactoryV1.from_entries(journal, history)
        await self._event_bus.publish(publications)

        return True

    def _evaluate(
        self,
        command: T,
        events: list[DomainEvent],
        history: list[DomainEvent],
        evidence: MemberEvidenceAggregate,
    ) -> list[DomainEvent]:
        if isinstance(command, ReevaluateMemberReconciliationCommand):
            return self._factory.reevaluate(
                events, history, stream=evidence, decided_at=command.decided_at
            )

        review = MemberReconciliationAggregate.rehydrate(events)
        result = self._factory.from_evidence(
            review,
            history,
            decided_at=command.decided_at,
            stream=evidence,
            expected_review_version=AggregateVersion(command.expected_review_version),
            expected_evidence_version=AggregateVersion(
                command.expected_evidence_version
            ),
        )

        if result is None:
            return []

        review.observe(result)

        return review.pull_events()
