import logging
from dataclasses import dataclass
from typing import override

from src.application.command.member.role_deletion import RoleAssignmentCloser
from src.application.command.observation import ObservationHandler
from src.application.command.role.observe_guild_role.command import (
    ObserveGuildRoleCommand,
)
from src.application.command.role.observe_guild_role.exception import (
    ObservationIdentityConflictException,
)
from src.application.command.role.snapshots import RoleSnapshotFactory
from src.application.command.role.validator import validate_role
from src.application.ports.event_bus import EventBus
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.domain.aggregates.member.exception import MemberObservationConflictException
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.aggregates.role.exception import GuildRoleAggregateException
from src.domain.event.base import DomainEvent
from src.domain.event.role import GuildRoleDeletedDomainEvent, GuildRoleDomainEvent
from src.domain.event_store.base import AggregateType, StreamKey
from src.domain.factories.role import GuildRoleEventFactory
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.guild_role.base import RoleKey, RoleObservation
from src.domain.values.member.base import Delivery, Source
from src.domain.values.role import RoleDiscordIdValue

logger = logging.getLogger(__name__)


def _role_before(
    command: ObserveGuildRoleCommand,
    history: list[DomainEvent],
) -> GuildRoleAggregate:
    if command.action not in ("snapshot", "update"):
        raise ObservationIdentityConflictException()

    earlier: list[DomainEvent] = [
        event
        for event in history
        if isinstance(event, GuildRoleDomainEvent)
        and event.observation.stream_position < command.stream_position
    ]

    if not earlier:
        raise ObservationIdentityConflictException()

    return GuildRoleAggregate.rehydrate(earlier)


@dataclass(
    slots=True,
    kw_only=True,
)
class ObserveGuildRoleCommandHandler(ObservationHandler[ObserveGuildRoleCommand]):
    _assignments: RoleAssignmentCloser
    _event_bus: EventBus
    _positions: DirectoryPositionReader

    @override
    async def handle(self, command: ObserveGuildRoleCommand) -> None:
        context = self._log_context(logger, command, role_discord_id=command.role_id)

        with context:
            validate_role(command)

            key = StreamKey(
                aggregate_type=AggregateType.GUILD_ROLE,
                guild_id=command.guild_id,
                entity_id=command.role_id,
            )
            loaded = await self._load(key, GuildRoleAggregate, command.observation_id)

            if loaded is None:
                context.unchanged = True
                return

            role, history = loaded
            latest = await self._positions.latest_role_position(
                command.guild_id, command.role_id
            )
            late = command.stream_position < latest

            if late:
                role = _role_before(command, history)

            observation = RoleObservation(
                key=RoleKey(
                    guild_id=GuildDiscordIdValue(command.guild_id),
                    role_id=RoleDiscordIdValue(command.role_id),
                ),
                observation_id=command.observation_id,
                stream_position=command.stream_position,
                observed_at=command.observed_at,
                source=Source(command.source),
                delivery=Delivery(command.delivery),
            )

            if command.details is None:
                event = GuildRoleDeletedDomainEvent(
                    aggregate_id=role.id,
                    observation=observation,
                )

            else:
                event = GuildRoleEventFactory.from_observation(
                    role,
                    observation,
                    command.details,
                    created=command.action == "create",
                )

            try:
                role.observe(event)

            except GuildRoleAggregateException as err:
                raise ObservationIdentityConflictException() from err

            if role.current_version == role.loaded_version:
                context.unchanged = True
                return

            if late:
                raise ObservationIdentityConflictException()

            await self._save(command.observation_id, role)

            if isinstance(event, GuildRoleDeletedDomainEvent):
                try:
                    publications = await self._assignments.close(event)

                except MemberObservationConflictException as err:
                    raise ObservationIdentityConflictException() from err

                await self._event_bus.publish(
                    (*publications, event) if publications else event
                )

            else:
                await self._event_bus.publish(RoleSnapshotFactory.from_role(role))
