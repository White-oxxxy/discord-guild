from uuid import UUID

from src.application.command.member.add_member_reconciliation_evidence.command import (
    AddMemberReconciliationEvidenceCommand,
)
from src.application.command.member.finish_member_reconciliation.command import (
    FinishMemberReconciliationCommand,
)
from src.application.command.member.open_member_reconciliation.command import (
    OpenMemberReconciliationCommand,
)
from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.application.command.member.reevaluate_member_reconciliation.command import (
    ReevaluateMemberReconciliationCommand,
)
from src.application.command.member.review.exception import (
    InvalidMemberReviewCommandException,
    MemberReviewConflictException,
)
from src.application.command.validator import utc, valid_id
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberFactDomainEvent,
    MemberFactRevisionDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationFinishedDomainEvent,
)
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.exception import ValueObjectException
from src.domain.values.member.reconciliation import (
    MemberRevisionProposal,
    RevisionAction,
)

type MemberReviewCommand = (
    OpenMemberReconciliationCommand
    | AddMemberReconciliationEvidenceCommand
    | FinishMemberReconciliationCommand
    | ReassessMemberReconciliationCommand
    | ReevaluateMemberReconciliationCommand
)


class MemberReviewCommandValidator:
    @staticmethod
    def validate(command: MemberReviewCommand) -> None:
        if (
            not valid_id(command.guild_id)
            or not valid_id(command.user_id)
            or not isinstance(command.decision_id, UUID)
            or command.decision_id.version != 7
        ):
            raise InvalidMemberReviewCommandException()

        if isinstance(command, ReevaluateMemberReconciliationCommand):
            if not utc(command.decided_at):
                raise InvalidMemberReviewCommandException()

            return

        if isinstance(command, ReassessMemberReconciliationCommand):
            if (
                not isinstance(command.result_event_id, UUID)
                or command.result_event_id.version != 7
                or not isinstance(command.trigger_event_id, UUID)
                or command.trigger_event_id.version != 7
                or not utc(command.decided_at)
            ):
                raise InvalidMemberReviewCommandException()

            return

        if isinstance(command, FinishMemberReconciliationCommand):
            if (
                type(command.expected_evidence_version) is not int
                or not 0 <= command.expected_evidence_version < 2**63
                or not utc(command.decided_at)
            ):
                raise InvalidMemberReviewCommandException()

            version = command.expected_review_version

        elif isinstance(command, AddMemberReconciliationEvidenceCommand):
            if not isinstance(command.evidence_id, UUID) or not command.evidence_id.int:
                raise InvalidMemberReviewCommandException()

            version = command.expected_review_version
        else:
            version = command.expected_member_version

        if type(version) is not int or not 0 < version < 2**63:
            raise InvalidMemberReviewCommandException()

    @staticmethod
    def proposal(command: OpenMemberReconciliationCommand) -> MemberRevisionProposal:
        try:
            return MemberRevisionProposal(
                fact_id=command.fact_id,
                expected_version=AggregateVersion(command.expected_member_version),
                action=RevisionAction(command.action),
                occurred_at=command.occurred_at,
                evidence_ids=command.evidence_ids,
            )
        except (ValueError, ValueObjectException) as error:
            raise InvalidMemberReviewCommandException() from error

    @staticmethod
    def validate_target(
        command: MemberReviewCommand,
        proposal: MemberRevisionProposal,
        history: list[DomainEvent],
    ) -> GuildMemberFactDomainEvent:
        if (
            isinstance(command, OpenMemberReconciliationCommand)
            and len(history) != proposal.expected_version.value
        ):
            raise MemberReviewConflictException()

        target = next(
            (
                event
                for event in history
                if isinstance(event, GuildMemberFactDomainEvent)
                and event.id == proposal.fact_id
            ),
            None,
        )

        if target is None:
            raise MemberReviewConflictException()

        owner = target.observation.key

        if (
            owner.guild_id.value != command.guild_id
            or owner.user_id.value != command.user_id
        ):
            raise CorruptedStreamException()

        return target

    @staticmethod
    def validate_sources(
        target: GuildMemberFactDomainEvent,
        history: list[DomainEvent],
        stream: MemberEvidenceAggregate | None,
        identities: frozenset[UUID],
    ) -> None:
        known = {target.observation.observation_id}
        known.update(
            event.observation.observation_id
            for event in history
            if isinstance(event, MemberFactRevisionDomainEvent)
            and event.fact_id == target.id
        )

        if stream is not None:
            known.update(item.observation.observation_id for item in stream.active)
            known.update(
                item.observation.observation_id
                for (_, period), item in stream.confirmed.items()
                if period == target.membership_id
            )

        if not identities <= known:
            raise MemberReviewConflictException()

    @staticmethod
    def validate_repeat(
        command: FinishMemberReconciliationCommand,
        result: MemberReconciliationFinishedDomainEvent,
    ) -> None:
        if (
            command.expected_review_version != result.review_version.value
            or command.expected_evidence_version != result.evidence_version.value
            or command.decided_at != result.decided_at
        ):
            raise MemberReviewConflictException()
