from dataclasses import fields
from datetime import UTC, datetime

from src.domain.event.base import DomainEvent
from src.domain.event.directory_sync import (
    GuildDirectorySyncCompletedDomainEvent,
    GuildDirectorySyncFailedDomainEvent,
)
from src.domain.event.member import (
    GuildMemberDomainEvent,
    GuildMemberFactDomainEvent,
    GuildMemberOpeningDomainEvent,
    GuildMemberProfileChangedDomainEvent,
    MemberFactCorrectedDomainEvent,
    MemberFactRevisionDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberFactTimeRevokedDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleEndingTimeConfirmedDomainEvent,
)
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReassessmentTriggeredDomainEvent,
    MemberReconciliationDomainEvent,
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationFinishedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
)
from src.domain.event.profile import DiscordProfileDomainEvent
from src.domain.event_store.base import DomainEventTypeMap
from src.domain.validators.directory_sync import valid_failure_code, valid_item_count
from src.domain.validators.discord_id import is_snowflake
from src.domain.validators.values import (
    non_blank,
    require_position,
    require_utc,
    require_uuid,
)
from src.domain.values.exception import ValueObjectException
from src.domain.values.member.base import Source
from src.domain.values.role import RoleDiscordIdValue
from src.infra.db.exception import (
    DomainEventConversionException,
    ModelConversionException,
)
from src.infra.db.models.event_store import DomainEventModel


def string_value(value: object) -> str:
    if not isinstance(value, str):
        raise ModelConversionException()

    return value


def utc_timestamp(value: datetime) -> str:
    if value.utcoffset() is None:
        raise ModelConversionException()

    return value.astimezone(UTC).isoformat()


DOMAIN_METADATA = frozenset(field.name for field in fields(DomainEvent))


class DomainEventModelValidator:
    def __init__(self, event_type_map: DomainEventTypeMap) -> None:
        self._event_type_map = event_type_map

    def validate(self, event: DomainEvent) -> None:
        event_class = self._event_type_map.get(event.type.value, event.version)

        if event_class is not type(event):
            raise DomainEventConversionException(event_id=event.id)

        self.validate_fields(event)

    @staticmethod
    def validate_fields(event: DomainEvent) -> None:
        try:
            require_uuid(event.id)
            require_uuid(event.aggregate_id.value)
            require_utc(event.created_at)

            if isinstance(event, MemberReconciliationDomainEvent):
                require_uuid(event.decision_id)

                if event.decision_id.version != 7:
                    raise DomainEventConversionException(event_id=event.id)

            if isinstance(
                event,
                (
                    MemberReassessmentOpenedDomainEvent,
                    MemberReassessmentTriggeredDomainEvent,
                ),
            ):
                reference = event.reference

                if any(
                    identity.version != 7
                    for identity in (
                        reference.decision_id,
                        reference.result_event_id,
                        reference.trigger_event_id,
                    )
                ):
                    raise DomainEventConversionException(event_id=event.id)

            if isinstance(event, MemberReconciliationEvidenceAddedDomainEvent):
                require_uuid(event.evidence_id)

            if isinstance(event, MemberReconciliationFinishedDomainEvent):
                require_utc(event.decided_at)

                if event.review_version.value == 0 or (
                    event.member_version is not None and event.member_version.value == 0
                ):
                    raise DomainEventConversionException(event_id=event.id)

            if isinstance(
                event, MemberReconciliationRejectedDomainEvent
            ) and not non_blank(event.reason):
                raise DomainEventConversionException(event_id=event.id)

            if isinstance(event, MemberEvidenceInvalidatedDomainEvent):
                require_uuid(event.observation_id)

                if not non_blank(event.reason):
                    raise DomainEventConversionException(event_id=event.id)

            if isinstance(
                event,
                (MemberJoinTimeObservedDomainEvent, MemberPresenceConfirmedDomainEvent),
            ) and (event.key != event.evidence.observation.key):
                raise DomainEventConversionException(event_id=event.id)

            if isinstance(event, MemberPresenceConfirmedDomainEvent):
                require_uuid(event.original_observation_id)

                if (
                    event.original_observation_id
                    == event.evidence.observation.observation_id
                ):
                    raise DomainEventConversionException(event_id=event.id)

            if isinstance(
                event, (GuildMemberDomainEvent, MemberPresenceConfirmedDomainEvent)
            ):
                require_uuid(event.membership_id)

            if isinstance(event, MemberFactTimeRevokedDomainEvent):
                require_uuid(event.time_event_id)

            if isinstance(event, MemberRoleEndingTimeConfirmedDomainEvent):
                require_uuid(event.departure_fact_id)

            if isinstance(event, MemberFactRevisionDomainEvent):
                require_uuid(event.fact_id)
                require_position(event.revision, minimum=2)

                if event.revision >= 2**32:
                    raise DomainEventConversionException(event_id=event.id)

            if isinstance(
                event,
                (MemberFactTimeConfirmedDomainEvent, MemberFactCorrectedDomainEvent),
            ) or (
                isinstance(
                    event,
                    (
                        GuildMemberFactDomainEvent,
                        GuildMemberProfileChangedDomainEvent,
                        DiscordProfileDomainEvent,
                    ),
                )
                and event.occurred_at is not None
            ):
                require_utc(event.occurred_at)

        except ValueObjectException as err:
            raise DomainEventConversionException(event_id=event.id) from err

        if isinstance(
            event, GuildDirectorySyncCompletedDomainEvent
        ) and not valid_item_count(event.item_count):
            raise DomainEventConversionException(event_id=event.id)

        if isinstance(
            event, GuildDirectorySyncFailedDomainEvent
        ) and not valid_failure_code(event.failure_code):
            raise DomainEventConversionException(event_id=event.id)

        if isinstance(event, GuildMemberAuditObservedDomainEvent) and (
            event.observation.source is not Source.AUDIT
            or event.entry.audit_created_at > event.observation.observed_at
        ):
            raise DomainEventConversionException(event_id=event.id)

        if isinstance(event, GuildMemberOpeningDomainEvent) and (
            event.membership_id != event.id
        ):
            raise DomainEventConversionException(event_id=event.id)

        if isinstance(event, MemberRoleDomainEvent) and (
            not isinstance(event.role_id, RoleDiscordIdValue)
            or not is_snowflake(event.role_id.value)
        ):
            raise DomainEventConversionException(event_id=event.id)

    def resolve(self, model: DomainEventModel) -> type[DomainEvent]:
        event_class = self._event_type_map.get(model.event_type, model.schema_version)

        if not isinstance(model.payload, dict) or DOMAIN_METADATA.intersection(
            model.payload
        ):
            raise DomainEventConversionException(event_id=model.event_id)

        return event_class
