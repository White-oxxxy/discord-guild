from operator import attrgetter

from adaptix import P
from adaptix.conversion import (
    allow_unlinked_optional,
    impl_converter,
    link,
)

from src.application.dto.history import MemberRoleRevision, MembershipRevision
from src.application.event.member import DiscordProfileSnapshot, GuildMemberSnapshot
from src.application.event.role import GuildRoleSnapshot
from src.application.ports.event_bus import PublishedEvent
from src.domain.event.member import GuildMemberLeftDomainEvent
from src.domain.event.role import GuildRoleDeletedDomainEvent
from src.domain.values.member.base import MemberRoles, Source
from src.domain.values.profile.base import UNSET
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.discord_profile import (
    DiscordProfileSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_history import (
    GuildMemberRoleRecordedIntegrationEvent,
    GuildMembershipRecordedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMemberRoles,
    GuildMembershipEndedIntegrationEvent,
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_role import (
    GuildRoleDeletedIntegrationEvent,
    GuildRoleSnapshotIntegrationEvent,
)


def _optional[T](value: T | UNSET) -> T | None:
    return None if value is UNSET else value


def _roles(roles: MemberRoles | None) -> GuildMemberRoles | None:
    if roles is None:
        return None

    return GuildMemberRoles(role_ids=tuple(sorted(role.value for role in roles.ids)))


_SNAPSHOT = (
    link(P.aggregate_id, P.aggregate_id, coercer=str),
    allow_unlinked_optional(P.ANY),
)


_HISTORY = (
    link(P.aggregate_id, P.aggregate_id, coercer=str),
    link(P.recorded_at, P.accurate_at),
    link(P.source, P.source, coercer=attrgetter("value")),
    link(P.delivery, P.delivery, coercer=attrgetter("value")),
)


_DOMAIN_EVENT = (
    link(P.id, P.event_id),
    link(
        P.aggregate_id,
        P.aggregate_id,
        coercer=lambda identity: str(identity.value),
    ),
    link(
        P.aggregate_version,
        P.aggregate_version,
        coercer=attrgetter("value"),
    ),
    link(
        P.observation,
        P.guild_id,
        coercer=attrgetter("key.guild_id.value"),
    ),
)


class DirectoryEventConvertor:
    @staticmethod
    @impl_converter(recipe=_HISTORY)
    def from_membership_revision(
        event: MembershipRevision,
    ) -> GuildMembershipRecordedIntegrationEvent: ...

    @staticmethod
    @impl_converter(recipe=_HISTORY)
    def from_role_revision(
        event: MemberRoleRevision,
    ) -> GuildMemberRoleRecordedIntegrationEvent: ...

    @staticmethod
    @impl_converter(
        recipe=[
            link(P.profile, P.username, coercer=lambda p: _optional(p.username)),
            link(P.profile, P.global_name, coercer=lambda p: _optional(p.global_name)),
            link(P.profile, P.avatar_hash, coercer=lambda p: _optional(p.avatar_hash)),
            link(P.profile, P.banner_hash, coercer=lambda p: _optional(p.banner_hash)),
            link(P.profile, P.is_bot, coercer=lambda p: _optional(p.is_bot)),
            *_SNAPSHOT,
        ]
    )
    def from_profile(
        event: DiscordProfileSnapshot,
    ) -> DiscordProfileSnapshotIntegrationEvent: ...

    @staticmethod
    @impl_converter(
        recipe=[
            link(P.roles, P.roles, coercer=_roles),
            link(
                P.profile,
                P.nickname,
                coercer=lambda p: _optional(p.nickname) if p else None,
            ),
            link(
                P.profile,
                P.avatar_hash,
                coercer=lambda p: _optional(p.avatar_hash) if p else None,
            ),
            link(
                P.profile,
                P.banner_hash,
                coercer=lambda p: _optional(p.banner_hash) if p else None,
            ),
            *_SNAPSHOT,
        ]
    )
    def from_member(
        event: GuildMemberSnapshot,
    ) -> GuildMemberSnapshotIntegrationEvent: ...

    @staticmethod
    @impl_converter(
        recipe=[
            *_DOMAIN_EVENT,
            link(
                P.observation,
                P.user_id,
                coercer=attrgetter("key.user_id.value"),
            ),
            link(
                P.observation,
                P.end_observed_at,
                coercer=attrgetter("observed_at"),
            ),
            link(P.occurred_at, P.left_at),
            link(P.created_at, P.accurate_at),
            link(
                P.observation,
                P.end_reason,
                coercer=lambda observation: "gateway"
                if observation.source == Source.GATEWAY
                else "reconciliation",
            ),
            allow_unlinked_optional(P.ANY),
        ]
    )
    def from_departure(
        event: GuildMemberLeftDomainEvent,
    ) -> GuildMembershipEndedIntegrationEvent: ...

    @staticmethod
    @impl_converter(
        recipe=[
            link(P.details, P.name, coercer=attrgetter("name")),
            link(P.details, P.position, coercer=attrgetter("position")),
            *_SNAPSHOT,
        ]
    )
    def from_role(
        event: GuildRoleSnapshot,
    ) -> GuildRoleSnapshotIntegrationEvent: ...

    @staticmethod
    @impl_converter(
        recipe=[
            *_DOMAIN_EVENT,
            link(P.created_at, P.accurate_at),
            link(P.observation, P.role_id, coercer=attrgetter("key.role_id.value")),
            link(
                P.observation,
                P.valid_from,
                coercer=lambda observation: observation.occurred_at
                or observation.observed_at,
            ),
            allow_unlinked_optional(P.ANY),
        ]
    )
    def from_role_deletion(
        event: GuildRoleDeletedDomainEvent,
    ) -> GuildRoleDeletedIntegrationEvent: ...


def to_outbox_event(event: PublishedEvent) -> BaseIntegrationEvent:
    match event:
        case MembershipRevision():
            return DirectoryEventConvertor.from_membership_revision(event)

        case MemberRoleRevision():
            return DirectoryEventConvertor.from_role_revision(event)

        case DiscordProfileSnapshot():
            return DirectoryEventConvertor.from_profile(event)

        case GuildMemberSnapshot():
            return DirectoryEventConvertor.from_member(event)

        case GuildMemberLeftDomainEvent():
            return DirectoryEventConvertor.from_departure(event)

        case GuildRoleSnapshot():
            return DirectoryEventConvertor.from_role(event)

        case GuildRoleDeletedDomainEvent():
            return DirectoryEventConvertor.from_role_deletion(event)
