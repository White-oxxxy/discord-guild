from adaptix import P
from adaptix.conversion import impl_converter, link_function

from src.application.command.role.observe_guild_role.command import (
    ObserveGuildRoleCommand,
)
from src.domain.values.guild_role.base import RoleDetails
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildRoleObservedIntegrationEvent,
)


def _details(event: GuildRoleObservedIntegrationEvent) -> RoleDetails | None:
    if event.name is None or event.position is None:
        return None

    return RoleDetails(name=event.name, position=event.position)


class RoleObservationConvertor:
    @staticmethod
    @impl_converter(recipe=[link_function(_details, P.details)])
    def to_command(
        event: GuildRoleObservedIntegrationEvent,
    ) -> ObserveGuildRoleCommand: ...
