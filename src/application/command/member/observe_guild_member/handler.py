import logging
from dataclasses import dataclass
from typing import override

from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.command.member.late import resolve_late_member
from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    MissingMemberTransitionException,
    ObservationIdentityConflictException,
)
from src.application.command.member.reconciliation import (
    needs_predecessor,
    recover_departure,
)
from src.application.command.member.snapshots import SnapshotFactory
from src.application.command.member.validator import validate_member
from src.application.command.observation import ObservationHandler
from src.application.ports.event_bus import EventBus
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.application.ports.readers.member_role.reader import MemberRoleReader
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member.exception import (
    InvalidFactRevisionException,
    MemberObservationConflictException,
    MembershipConflictException,
)
from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.entities.member import MemberFact
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberOpeningDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
)
from src.domain.event_store.base import MEMBER_HISTORY, AggregateType, StreamKey
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.profile import DiscordProfileEventFactory
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import (
    Delivery,
    MemberKey,
    MemberObservation,
    MemberRoles,
    Source,
)
from src.domain.values.profile.base import ProfileObservation
from src.domain.values.role import RoleDiscordIdValue
from src.domain.values.user import UserDiscordIdValue

logger = logging.getLogger(__name__)


def _opening_fact(
    member: GuildMemberAggregate,
    history: list[DomainEvent],
) -> MemberFact | None:
    if member.membership_id is None or member.joined_at is not None:
        return None

    latest = None

    for event in reversed(history):
        if (
            isinstance(event, MemberFactTimeConfirmedDomainEvent)
            and event.fact_id == member.membership_id
            and latest is None
        ):
            latest = event

        if (
            isinstance(event, GuildMemberOpeningDomainEvent)
            and event.id == member.membership_id
        ):
            return MemberFact(
                id=EntityIdValue(event.id),
                origin=event,
                revision=latest.revision if latest is not None else 1,
                occurred_at=latest.occurred_at
                if latest is not None
                else event.occurred_at,
            )

    raise InvalidFactRevisionException()


@dataclass(
    slots=True,
    kw_only=True,
)
class ObserveGuildMemberCommandHandler(ObservationHandler[ObserveGuildMemberCommand]):
    _event_bus: EventBus
    _member_roles: MemberRoleReader
    _positions: DirectoryPositionReader

    @override
    async def handle(self, command: ObserveGuildMemberCommand) -> None:
        context = self._log_context(logger, command, user_discord_id=command.user_id)

        with context:
            validate_member(command)

            key = StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER,
                guild_id=command.guild_id,
                entity_id=command.user_id,
            )
            loaded = await self._load(key, GuildMemberAggregate, command.observation_id)

            if loaded is None:
                context.unchanged = True
                return

            member, history = loaded
            latest_member = await self._positions.latest_member_position(
                command.guild_id, command.user_id
            )

            latest = latest_member
            if member.last_observation is not None:
                latest = max(latest_member, member.last_observation.position)

            historical = None

            if command.stream_position < latest:
                historical = await resolve_late_member(
                    command, history, self._event_store, self._positions
                )

                if historical is None:
                    context.unchanged = True
                    return

            observation = MemberObservation(
                key=MemberKey(
                    guild_id=GuildDiscordIdValue(command.guild_id),
                    user_id=UserDiscordIdValue(command.user_id),
                ),
                observation_id=command.observation_id,
                position=command.stream_position,
                observed_at=command.observed_at,
                source=Source(command.source),
                delivery=Delivery(command.delivery),
            )

            try:
                if historical is not None:
                    changes = MemberEventFactory.from_observation(
                        historical,
                        observation,
                        joined=False,
                        joined_at=command.joined_at,
                        opening_fact=_opening_fact(historical, history),
                    )
                else:
                    departures = await recover_departure(
                        command,
                        member,
                        self._positions,
                        self._event_store,
                        latest_member,
                    )

                    for departure in departures:
                        member.observe(departure)

                    changes = self._member_events(command, member, observation, history)

                for event in changes:
                    member.observe(event)

            except MembershipConflictException as err:
                if historical is None and needs_predecessor(command, member):
                    through = await self._positions.applied_position(command.guild_id)

                    if command.stream_position > through + 1:
                        raise MissingMemberTransitionException() from err

                raise ObservationIdentityConflictException() from err

            except (
                InvalidFactRevisionException,
                MemberObservationConflictException,
            ) as err:
                raise ObservationIdentityConflictException() from err

            added = tuple(
                event.role_id.value
                for event in changes
                if isinstance(
                    event,
                    (MemberRoleAssignedDomainEvent, MemberRoleDiscoveredDomainEvent),
                )
            )

            if added and await self._member_roles.has_deleted_role(
                command.guild_id, added
            ):
                raise ObservationIdentityConflictException()

            profile_changed = historical is None and await self._observe_profile(
                command, observation
            )
            saved, entries = await self._save(command.observation_id, member)

            if historical is not None:
                context.unchanged = not saved

            elif saved and isinstance(saved[-1], GuildMemberLeftDomainEvent):
                await self._event_bus.publish(saved[-1])

            elif saved or command.action == "snapshot":
                for event in saved:
                    if isinstance(event, GuildMemberLeftDomainEvent):
                        await self._event_bus.publish(event)

                snapshot = SnapshotFactory.from_member(
                    member,
                    valid_from=command.observed_at,
                    sync_id=command.sync_id,
                )
                await self._event_bus.publish(snapshot)

            else:
                context.unchanged = not profile_changed

            for entry in entries:
                if entry.sequence_name == MEMBER_HISTORY:
                    revision = MemberHistoryFactoryV1.from_entry(entry, history)
                    await self._event_bus.publish(revision)

    @staticmethod
    def _member_events(
        command: ObserveGuildMemberCommand,
        member: GuildMemberAggregate,
        observation: MemberObservation,
        history: list[DomainEvent],
    ) -> list[GuildMemberDomainEvent]:
        if command.action == "remove":
            period = member.membership_id

            if period is None:
                raise MembershipConflictException()

            return MemberEventFactory.departure(
                member, observation, period, joined_at=command.joined_at
            )

        roles = None
        if command.role_ids is not None:
            roles = MemberRoles(
                ids=frozenset(RoleDiscordIdValue(role) for role in command.role_ids)
            )

        return MemberEventFactory.from_observation(
            member,
            observation,
            joined=command.action == "add",
            joined_at=command.joined_at,
            roles=roles,
            profile=command.member_profile,
            profile_occurred_at=command.member_profile_occurred_at,
            opening_fact=_opening_fact(member, history)
            if command.joined_at is not None
            else None,
        )

    async def _observe_profile(
        self,
        command: ObserveGuildMemberCommand,
        observation: MemberObservation,
    ) -> bool:
        if command.discord_profile is None:
            return False

        key = StreamKey(
            aggregate_type=AggregateType.DISCORD_PROFILE,
            entity_id=command.user_id,
        )
        loaded = await self._load(key, DiscordProfileAggregate, command.observation_id)

        if loaded is None:
            return False

        profile, _ = loaded
        event = DiscordProfileEventFactory.from_observation(
            profile,
            ProfileObservation(
                user_id=observation.key.user_id,
                observation_id=observation.observation_id,
                source=observation.source,
                delivery=observation.delivery,
                observed_at=observation.observed_at,
            ),
            command.discord_profile,
            occurred_at=command.discord_profile_occurred_at,
        )
        profile.observe(event)

        await self._save(command.observation_id, profile)
        await self._event_bus.publish(SnapshotFactory.from_profile(profile))

        return True
