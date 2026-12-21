import logging
from dataclasses import dataclass, replace
from typing import override

from src.application.command.member.finish_member_reconciliation.command import (
    FinishMemberReconciliationCommand,
)
from src.application.command.member.finish_member_reconciliation.factory import (
    MemberReviewRevisionFactory,
)
from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.command.member.review.base import MemberReviewHandler
from src.application.command.member.review.exception import (
    MemberReviewConflictException,
)
from src.application.ports.event_bus import EventBus
from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_reconciliation.exception import (
    MemberReconciliationAggregateException,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
)
from src.domain.event_store.base import (
    MEMBER_HISTORY,
    AggregateType,
    StreamAppend,
    StreamKey,
)
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.factories.member_reconciliation import MemberReconciliationEventFactory
from src.domain.values.aggregate import AggregateVersion

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class FinishMemberReconciliationCommandHandler(
    MemberReviewHandler[FinishMemberReconciliationCommand]
):
    _factory: MemberReconciliationEventFactory
    _event_bus: EventBus

    @override
    async def handle(self, command: FinishMemberReconciliationCommand) -> None:
        context = self._log_context(logger, command)

        with context:
            self._validator.validate(command)
            review = await self._load(command)

            if review is None or review.proposal is None:
                raise MemberReviewConflictException()

            if review.result is not None:
                self._validator.validate_repeat(command, review.result)
                context.unchanged = True
                return

            history, target, evidence = await self._load_sources(
                command, review.proposal
            )

            if evidence is None:
                evidence = MemberEvidenceAggregate(
                    id=MemberEvidenceAggregate.new_stream_id()
                )

            try:
                result = self._factory.from_evidence(
                    review,
                    history,
                    decided_at=command.decided_at,
                    stream=evidence,
                    expected_review_version=AggregateVersion(
                        command.expected_review_version
                    ),
                    expected_evidence_version=AggregateVersion(
                        command.expected_evidence_version
                    ),
                )

                if result is None:
                    context.unchanged = True
                    return

                review.observe(result)

                revision = None

                if isinstance(result, MemberReconciliationAcceptedDomainEvent):
                    revision = MemberReviewRevisionFactory.from_decision(
                        result, review.proposal, target, history
                    )
            except (
                MemberReconciliationAggregateException,
                InvalidFactRevisionException,
            ) as error:
                raise MemberReviewConflictException() from error

            member_key = StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER,
                guild_id=command.guild_id,
                entity_id=command.user_id,
            )
            evidence_key = replace(
                member_key, aggregate_type=AggregateType.MEMBER_EVIDENCE
            )
            expected_versions = {evidence_key: result.evidence_version}
            streams = [
                StreamAppend(
                    events=review.pull_events(),
                    expected_version=review.loaded_version,
                )
            ]

            if revision is None:
                expected_versions[member_key] = review.proposal.expected_version
            else:
                streams.insert(0, revision)

            entries = await self._event_store.save_batch(
                streams,
                expected_versions=expected_versions,
                observation_id=result.id if revision is not None else None,
            )

            if revision is None:
                if entries:
                    raise CorruptedStreamException()

                return

            journal = [
                entry for entry in entries if entry.sequence_name == MEMBER_HISTORY
            ]

            if [entry.event.id for entry in journal] != [
                event.id for event in revision.events
            ]:
                raise CorruptedStreamException()

            publications = MemberHistoryFactoryV1.from_entries(journal, history)
            await self._event_bus.publish(publications)
