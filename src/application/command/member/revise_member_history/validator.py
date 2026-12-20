from uuid import UUID

from src.application.command.member.revise_member_history.command import (
    ReviseMemberHistoryCommand,
)
from src.application.command.member.revise_member_history.exception import (
    InvalidRevisionCommandException,
    RevisionConflictException,
)
from src.application.command.validator import utc, validate_observation
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDomainEvent,
    MemberFactCorrectedDomainEvent,
    MemberFactRevisionDomainEvent,
    MemberRoleEndingTimeConfirmedDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.values.member.base import MemberObservation


class MemberRevisionCommandValidator:
    def validate(self, command: ReviseMemberHistoryCommand) -> None:
        validate_observation(command, InvalidRevisionCommandException, command.user_id)

        if (
            command.source != "reconciliation"
            or command.sync_id is not None
            or not isinstance(command.fact_id, UUID)
            or not command.fact_id.int
            or type(command.expected_version) is not int
            or not 0 < command.expected_version < 2**63
        ):
            raise InvalidRevisionCommandException()

        if command.action in ("correct", "complete_role_endings"):
            if (
                command.occurred_at is None
                or not utc(command.occurred_at)
                or command.occurred_at > command.observed_at
            ):
                raise InvalidRevisionCommandException()

        elif command.action != "retract" or command.occurred_at is not None:
            raise InvalidRevisionCommandException()

    def already_applied(
        self,
        history: list[DomainEvent],
        command: ReviseMemberHistoryCommand,
        evidence: MemberObservation,
    ) -> bool:
        for event in history:
            if not isinstance(event, GuildMemberDomainEvent):
                raise CorruptedStreamException()

            if event.observation.observation_id != command.observation_id:
                continue

            if (
                not isinstance(event, MemberFactRevisionDomainEvent)
                or event.aggregate_version.value != command.expected_version + 1
                or event.observation != evidence
            ):
                raise RevisionConflictException()

            if isinstance(event, MemberRoleEndingTimeConfirmedDomainEvent):
                if (
                    command.action != "complete_role_endings"
                    or event.departure_fact_id != command.fact_id
                    or event.occurred_at != command.occurred_at
                ):
                    raise RevisionConflictException()

                return True

            if event.fact_id != command.fact_id:
                raise RevisionConflictException()

            if (
                command.action == "correct"
                and isinstance(event, MemberFactCorrectedDomainEvent)
                and event.occurred_at == command.occurred_at
            ):
                return True

            if (
                isinstance(
                    event,
                    (MembershipRetractedDomainEvent, MemberRoleRetractedDomainEvent),
                )
                and command.action == "retract"
            ):
                return True

            raise RevisionConflictException()

        return False
