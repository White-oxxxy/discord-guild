import logging
from dataclasses import dataclass, replace
from typing import override

from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.application.command.member.review.base import MemberReviewHandler
from src.application.command.member.review.exception import (
    ManualMemberReviewRequiredException,
    MemberReviewConflictException,
)
from src.application.ports.event_bus import EventBus
from src.application.ports.readers.member_reassessment.reader import (
    MemberReassessmentReader,
)
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    MemberReconciliationAggregateException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    MemberFactTimeRevokedDomainEvent,
    MembershipCorrectedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReassessmentTriggeredDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
)
from src.domain.event_store.base import (
    MEMBER_HISTORY,
    AggregateType,
    StreamAppend,
    StreamKey,
)
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.factories.member_reassessment import MemberReassessmentFactory
from src.domain.policies.member_reassessment import ReassessmentVerdict
from src.domain.values.aggregate import AggregateVersion

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class ReassessMemberReconciliationCommandHandler(
    MemberReviewHandler[ReassessMemberReconciliationCommand]
):
    _links: MemberReassessmentReader
    _factory: MemberReassessmentFactory
    _event_bus: EventBus

    @override
    async def handle(self, command: ReassessMemberReconciliationCommand) -> None:
        context = self._log_context(logger, command)

        with context:
            self._validator.validate(command)
            context.unchanged = not await self._reassess(command)

    async def _reassess(self, command: ReassessMemberReconciliationCommand) -> bool:
        review_key = self._key(command)
        member_key = StreamKey(
            aggregate_type=AggregateType.GUILD_MEMBER,
            guild_id=command.guild_id,
            entity_id=command.user_id,
        )
        evidence_key = replace(member_key, aggregate_type=AggregateType.MEMBER_EVIDENCE)
        review, history, evidence = await self._load_histories(
            review_key, member_key, evidence_key
        )
        result = review[-1] if review else None

        if (
            not isinstance(result, MemberReconciliationAcceptedDomainEvent)
            or result.decision_id != command.decision_id
            or result.id != command.result_event_id
            or result.key.guild_id.value != command.guild_id
            or result.key.user_id.value != command.user_id
        ):
            raise MemberReviewConflictException()

        review_version = AggregateVersion(len(review))
        evidence_version = AggregateVersion(len(evidence))

        try:
            plan = self._factory.after_loss(
                review,
                history,
                evidence,
                trigger_event_id=command.trigger_event_id,
                decided_at=command.decided_at,
                expected_review_version=review_version,
                expected_member_version=AggregateVersion(len(history)),
                expected_evidence_version=evidence_version,
            )
        except (
            MemberReconciliationAggregateException,
            InvalidFactRevisionException,
        ) as error:
            raise MemberReviewConflictException() from error

        if isinstance(plan, ReassessmentVerdict):
            versions = {
                review_key: review_version,
                member_key: AggregateVersion(len(history)),
                evidence_key: evidence_version,
            }

            if plan is ReassessmentVerdict.OBSOLETE:
                return await self._route_trigger(command, result, history, versions)

            await self._event_store.save_batch([], expected_versions=versions)

            if plan is ReassessmentVerdict.MANUAL:
                raise ManualMemberReviewRequiredException()

            return False

        revoked, opened = plan
        member = GuildMemberAggregate.rehydrate(history)
        member.observe(revoked)

        linked_key = replace(review_key, entity_id=str(opened.decision_id))
        opened.aggregate_id = await self._event_store.get_or_create_stream(linked_key)
        linked = MemberReconciliationAggregate(id=opened.aggregate_id)
        linked.observe(opened)

        entries = await self._event_store.save_batch(
            [
                StreamAppend(
                    events=member.pull_events(), expected_version=member.loaded_version
                ),
                StreamAppend(
                    events=linked.pull_events(), expected_version=linked.loaded_version
                ),
            ],
            expected_versions={
                review_key: review_version,
                evidence_key: evidence_version,
            },
            observation_id=opened.id,
        )

        if (
            len(entries) != 1
            or entries[0].sequence_name != MEMBER_HISTORY
            or entries[0].event.id != revoked.id
        ):
            raise CorruptedStreamException()

        await self._event_bus.publish(
            MemberHistoryFactoryV1.from_entries(entries, history)
        )
        return True

    async def _route_trigger(
        self,
        command: ReassessMemberReconciliationCommand,
        result: MemberReconciliationAcceptedDomainEvent,
        history: list[DomainEvent],
        versions: dict[StreamKey, AggregateVersion],
    ) -> bool:
        correction_ids = {
            event.id
            for event in history
            if isinstance(event, MembershipCorrectedDomainEvent)
            and event.observation.observation_id == result.id
        }
        revoked = next(
            (
                event
                for event in history
                if isinstance(event, MemberFactTimeRevokedDomainEvent)
                and event.time_event_id in correction_ids
            ),
            None,
        )

        if revoked is None:
            await self._event_store.save_batch([], expected_versions=versions)
            return False

        opening_id = revoked.observation.observation_id
        stream = await self._links.find_opening(opening_id)

        if stream is None:
            raise CorruptedStreamException()

        events = await self._event_store.load(stream)
        opened = events[0] if events else None

        if (
            not isinstance(opened, MemberReassessmentOpenedDomainEvent)
            or opened.id != opening_id
            or opened.aggregate_id != stream
            or opened.key != result.key
            or opened.reference.result_event_id != result.id
            or opened.reference.decision_id != result.decision_id
            or opened.proposal.fact_id != revoked.fact_id
        ):
            raise CorruptedStreamException()

        linked = MemberReconciliationAggregate.rehydrate(events)

        if linked.result is not None or command.trigger_event_id in linked.trigger_ids:
            versions[replace(self._key(command), entity_id=str(opened.decision_id))] = (
                linked.loaded_version
            )
            await self._event_store.save_batch([], expected_versions=versions)
            return False

        trigger = MemberReassessmentTriggeredDomainEvent(
            aggregate_id=stream,
            key=result.key,
            decision_id=opened.decision_id,
            reference=replace(
                opened.reference, trigger_event_id=command.trigger_event_id
            ),
        )
        linked.observe(trigger)
        await self._event_store.save_batch(
            [
                StreamAppend(
                    events=linked.pull_events(), expected_version=linked.loaded_version
                )
            ],
            expected_versions=versions,
            observation_id=trigger.id,
        )

        return True

    async def _load_histories(
        self,
        review_key: StreamKey,
        member_key: StreamKey,
        evidence_key: StreamKey,
    ) -> tuple[list[DomainEvent], list[DomainEvent], list[DomainEvent]]:
        review_id = await self._event_store.find_stream(review_key)
        member_id = await self._event_store.find_stream(member_key)

        if review_id is None or member_id is None:
            raise MemberReviewConflictException()

        evidence_id = await self._event_store.find_stream(evidence_key)
        streams = [review_id, member_id]

        if evidence_id is not None:
            streams.append(evidence_id)

        histories = await self._event_store.load_many(streams)

        for stream in streams:
            if stream not in histories or any(
                event.aggregate_id != stream for event in histories[stream]
            ):
                raise CorruptedStreamException()

        review = histories[review_id]
        history = histories[member_id]
        evidence = histories[evidence_id] if evidence_id is not None else []

        return review, history, evidence
