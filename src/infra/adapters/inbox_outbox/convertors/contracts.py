from collections.abc import ItemsView, ValuesView
from dataclasses import fields

from src.domain.event.base import DomainEvent
from src.infra.adapters.inbox_outbox.exception.integration import (
    IntegrationEventAlreadyRegisteredException,
    IntegrationEventNotRegisteredException,
    InvalidIntegrationEventContractException,
)
from src.infra.adapters.message_broker.integration_events import (
    directory_observation,
    discord_profile,
    guild_channel,
    guild_history,
    guild_member,
    guild_member_sync,
    guild_role,
    history_coverage,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


class IntegrationEventTypeMap:
    def __init__(self) -> None:
        self._map: dict[tuple[str, str, int], type[BaseIntegrationEvent]] = {}
        self._owners: dict[tuple[str, str], type[DomainEvent] | None] = {}
        self._by_domain: dict[type[DomainEvent], type[BaseIntegrationEvent]] = {}
        self._outgoing: set[type[BaseIntegrationEvent]] = set()

    @staticmethod
    def _key(event_class: type[BaseIntegrationEvent]) -> tuple[str, str, int]:
        defaults = {field.name: field.default for field in fields(event_class)}
        source_context = defaults["source_context"]
        event_type = defaults["event_type"]
        event_version = defaults["event_version"]

        if (
            not isinstance(source_context, str)
            or not source_context.strip()
            or not isinstance(event_type, str)
            or not event_type.strip()
            or type(event_version) is not int
            or event_version < 1
        ):
            raise InvalidIntegrationEventContractException(
                event_name=event_class.__name__
            )

        return source_context, event_type, event_version

    def register(
        self,
        domain_event_class: type[DomainEvent],
        event_class: type[BaseIntegrationEvent],
    ) -> None:
        self._register(event_class, domain_event_class, outgoing=True)

    def register_incoming(
        self,
        event_class: type[BaseIntegrationEvent],
    ) -> None:
        self._register(event_class, None, outgoing=False)

    def register_outgoing(
        self,
        event_class: type[BaseIntegrationEvent],
    ) -> None:
        self._register(event_class, None, outgoing=True)

    def can_publish(self, event_class: type[BaseIntegrationEvent]) -> bool:
        return event_class in self._outgoing

    def _register(
        self,
        event_class: type[BaseIntegrationEvent],
        domain_event_class: type[DomainEvent] | None,
        *,
        outgoing: bool,
    ) -> None:
        key = self._key(event_class)
        source_context, event_type, event_version = key
        family = (source_context, event_type)
        current = (
            self._by_domain.get(domain_event_class)
            if domain_event_class is not None
            else None
        )
        active = self._key(current) if current is not None else None

        if (
            self._owners.get(family, domain_event_class) is not domain_event_class
            or (active is not None and active[:2] != family)
            or self._map.get(key, event_class) is not event_class
            or (key in self._map and self.can_publish(event_class) != outgoing)
        ):
            raise IntegrationEventAlreadyRegisteredException(
                event_name=f"{source_context}.{event_type} v{event_version}",
            )

        self._owners[family] = domain_event_class
        self._map[key] = event_class

        if outgoing:
            self._outgoing.add(event_class)

        if domain_event_class is not None and (
            active is None or event_version > active[2]
        ):
            self._by_domain[domain_event_class] = event_class

    def get(
        self,
        source_context: str,
        event_type: str,
        event_version: int,
    ) -> type[BaseIntegrationEvent]:
        event_class = self._map.get((source_context, event_type, event_version))

        if type(event_version) is not int or event_class is None:
            raise IntegrationEventNotRegisteredException(
                event_name=f"{source_context}.{event_type} v{event_version}"
            )

        return event_class

    def get_by_domain(
        self,
        domain_event_class: type[DomainEvent],
    ) -> type[BaseIntegrationEvent]:
        event_class = self._by_domain.get(domain_event_class)

        if event_class is None:
            raise IntegrationEventNotRegisteredException(
                event_name=domain_event_class.__name__
            )

        return event_class

    def items(self) -> ItemsView[type[DomainEvent], type[BaseIntegrationEvent]]:
        return self._by_domain.items()

    def values(self) -> ValuesView[type[BaseIntegrationEvent]]:
        return self._map.values()

    def __contains__(self, item: tuple[str, str, int]) -> bool:
        return item in self._map

    def __len__(self) -> int:
        return len(self._map)

    def __repr__(self) -> str:
        return f"IntegrationEventTypeMap({self._map})"


def create_integration_event_type_map() -> IntegrationEventTypeMap:
    contracts = IntegrationEventTypeMap()

    contracts.register_incoming(
        directory_observation.GuildMemberObservedIntegrationEvent
    )
    contracts.register_incoming(directory_observation.GuildRoleObservedIntegrationEvent)
    contracts.register_incoming(
        directory_observation.GuildMemberAuditObservedIntegrationEvent
    )
    contracts.register_incoming(
        directory_observation.GuildDirectorySyncObservedIntegrationEvent
    )
    contracts.register_incoming(
        history_coverage.CollectionCoverageChangedIntegrationEvent
    )

    contracts.register_outgoing(guild_channel.GuildChannelSnapshotIntegrationEvent)
    contracts.register_outgoing(guild_channel.GuildChannelDeletedIntegrationEvent)
    contracts.register_outgoing(discord_profile.DiscordProfileSnapshotIntegrationEvent)
    contracts.register_outgoing(guild_history.GuildMembershipRecordedIntegrationEvent)
    contracts.register_outgoing(guild_history.GuildMemberRoleRecordedIntegrationEvent)
    contracts.register_outgoing(
        history_coverage.GuildHistoryCoverageChangedIntegrationEvent
    )
    contracts.register_outgoing(guild_member.GuildMemberSnapshotIntegrationEvent)
    contracts.register_outgoing(guild_member.GuildMembershipEndedIntegrationEvent)
    contracts.register_outgoing(
        guild_member_sync.GuildMemberSyncStartedIntegrationEvent
    )
    contracts.register_outgoing(
        guild_member_sync.GuildMemberSyncCompletedIntegrationEvent
    )
    contracts.register_outgoing(guild_member_sync.GuildMemberSyncFailedIntegrationEvent)
    contracts.register_outgoing(guild_role.GuildRoleSnapshotIntegrationEvent)
    contracts.register_outgoing(guild_role.GuildRoleDeletedIntegrationEvent)

    return contracts
