from datetime import datetime
from operator import attrgetter
from uuid import UUID

from adaptix import (
    Chain,
    ExtraForbid,
    P,
    Retort,
    dumper,
    loader,
    name_mapping,
    validator,
)
from adaptix.conversion import allow_unlinked_optional, impl_converter, link

from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDiscoveredDomainEvent,
    GuildMemberJoinedDomainEvent,
    GuildMemberOpeningDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
    MemberReconciliationUnchangedDomainEvent,
)
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.guild_role.base import RoleDetails
from src.domain.values.profile.base import DiscordProfile, MemberProfile
from src.domain.values.role import RoleDiscordIdValue
from src.domain.values.user import UserDiscordIdValue
from src.infra.db.exception import DomainEventConversionException
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.validators.domain_event import (
    DOMAIN_METADATA,
    string_value,
    utc_timestamp,
)

_STRING_VALUES = (
    GuildDiscordIdValue,
    RoleDiscordIdValue,
    UserDiscordIdValue,
)


class DomainEventModelConvertor:
    _retort = Retort(
        recipe=[
            name_mapping(DiscordProfile, omit_default=True),
            name_mapping(MemberProfile, omit_default=True),
            name_mapping(RoleDetails, omit_default=True),
            name_mapping(
                P[GuildMemberDiscoveredDomainEvent, GuildMemberJoinedDomainEvent],
                skip={"membership_id"},
            ),
            name_mapping(
                P[
                    MemberReconciliationAcceptedDomainEvent,
                    MemberReconciliationRejectedDomainEvent,
                    MemberReconciliationUnchangedDomainEvent,
                ],
                omit_default={"member_version"},
            ),
            name_mapping(extra_in=ExtraForbid()),
            name_mapping(DomainEvent, skip={"id", "created_at", "type", "version"}),
            *(dumper(tp, attrgetter("value")) for tp in _STRING_VALUES),
            *(
                loader(tp, lambda value, cls=tp: cls(_value=string_value(value)))
                for tp in _STRING_VALUES
            ),
            dumper(EntityIdValue, lambda value: str(value.value)),
            loader(EntityIdValue, lambda value: EntityIdValue(UUID(value))),
            dumper(AggregateVersion, attrgetter("value")),
            loader(AggregateVersion, AggregateVersion),
            dumper(datetime, utc_timestamp),
            validator(datetime, lambda value: value.utcoffset() is not None),
            dumper(tuple, list, chain=Chain.LAST),
        ]
    )

    @staticmethod
    @impl_converter(
        recipe=[
            link(P.id, P.event_id),
            link(P.type, P.event_type, coercer=attrgetter("value")),
            link(P.version, P.schema_version),
            link(P.aggregate_id, P.aggregate_id, coercer=attrgetter("value")),
            link(P.aggregate_version, P.aggregate_version, coercer=attrgetter("value")),
            allow_unlinked_optional(P.recorded_at),
        ]
    )
    def _to_model(
        event: DomainEvent,
        observation_id: UUID | None,
        payload: dict[str, object],
    ) -> DomainEventModel: ...

    def to_orm(
        self,
        event: DomainEvent,
        *,
        observation_id: UUID | None = None,
    ) -> DomainEventModel:
        try:
            data: dict[str, object] = self._retort.dump(event)
            payload = {
                key: value for key, value in data.items() if key not in DOMAIN_METADATA
            }

            return self._to_model(event, observation_id, payload)

        except Exception as err:
            raise DomainEventConversionException(event_id=event.id) from err

    def from_orm(
        self,
        model: DomainEventModel,
        event_class: type[DomainEvent],
    ) -> DomainEvent:
        try:
            event = self._retort.load(
                {
                    **model.payload,
                    "aggregate_id": str(model.aggregate_id),
                    "aggregate_version": model.aggregate_version,
                },
                event_class,
            )

        except Exception as err:
            raise DomainEventConversionException(event_id=model.event_id) from err

        event.id = model.event_id
        event.created_at = model.created_at

        if isinstance(event, GuildMemberOpeningDomainEvent):
            event.membership_id = event.id

        return event
