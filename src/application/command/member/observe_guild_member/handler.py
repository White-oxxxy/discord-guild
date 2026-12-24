import logging
from dataclasses import dataclass
from typing import override
from uuid import UUID

from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.command.member.late import LateMemberResolver
from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    MissingMemberTransitionException,
    ObservationIdentityConflictException,
)
from src.application.command.member.reconciliation import MemberTransitionRecovery
from src.application.command.member.snapshots import SnapshotFactory
from src.application.command.member.validator import MemberCommandValidator
from src.application.command.observation import ObservationHandler
from src.application.ports.event_bus import EventBus, PublishedEvent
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
    MemberFactRevisionDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
)
from src.domain.event_store.base import (
    MEMBER_HISTORY,
    AggregateType,
    SequenceEntry,
    StreamAppend,
    StreamKey,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.profile import DiscordProfileEventFactory
from src.domain.values.entity import EntityIdValue
from src.domain.values.member.base import (
    MemberObservation,
    MemberRoles,
)
from src.domain.values.role import RoleDiscordIdValue

logger = logging.getLogger(__name__)


def _opening_fact(
    member: GuildMemberAggregate,
    history: list[DomainEvent],
) -> MemberFact | None:
    if member.membership_id is None or member.joined_at is not None:
        return None

    revision = None

    for event in reversed(history):
        if (
            revision is None
            and isinstance(event, MemberFactRevisionDomainEvent)
            and event.fact_id == member.membership_id
        ):
            revision = event.revision

        if (
            isinstance(event, GuildMemberOpeningDomainEvent)
            and event.id == member.membership_id
        ):
            return MemberFact(
                id=EntityIdValue(event.id),
                origin=event,
                revision=revision or 1,
                occurred_at=member.joined_at,
            )

    raise InvalidFactRevisionException()


@dataclass(
    slots=True,
    kw_only=True,
)
class ObserveGuildMemberCommandHandler(ObservationHandler[ObserveGuildMemberCommand]):
    _event_bus: EventBus
    _observations: MemberObservationFactory
    _member_roles: MemberRoleReader
    _positions: DirectoryPositionReader
    _validator: MemberCommandValidator
    _late: LateMemberResolver
    _recovery: MemberTransitionRecovery

    @override
    async def handle(self, command: ObserveGuildMemberCommand) -> None:
        context = self._log_context(logger, command, user_discord_id=command.user_id)

        with context:
            self._validator.validate(command)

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
                historical = await self._late.resolve(command, history)

                if historical is None:
                    context.unchanged = True
                    return

            observation = self._observations.from_command(command)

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
                    departures = await self._recovery.recover_departure(
                        command,
                        member,
                        latest_member,
                    )

                    for departure in departures:
                        member.observe(departure)

                    changes = self._member_events(command, member, observation, history)

                for event in changes:
                    member.observe(event)

            except MembershipConflictException as err:
                if historical is None and await self._recovery.has_missing_predecessor(
                    command, member
                ):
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

            profile = None
            if historical is None:
                profile = await self._observe_profile(command, observation)

            saved, entries = await self._save_changes(
                command.observation_id, member, profile
            )

            publications: list[PublishedEvent] = []
            if profile is not None:
                publications.append(SnapshotFactory.from_profile(profile))

            if historical is not None:
                context.unchanged = not saved

            elif saved and isinstance(saved[-1], GuildMemberLeftDomainEvent):
                publications.append(saved[-1])

            elif saved or command.action == "snapshot":
                for event in saved:
                    if isinstance(event, GuildMemberLeftDomainEvent):
                        publications.append(event)

                snapshot = SnapshotFactory.from_member(
                    member,
                    valid_from=command.observed_at,
                    sync_id=command.sync_id,
                )
                publications.append(snapshot)

            else:
                context.unchanged = not publications

            for entry in entries:
                if entry.sequence_name == MEMBER_HISTORY:
                    revision = MemberHistoryFactoryV1.from_entry(entry, history)
                    publications.append(revision)

            if len(publications) == 1:
                await self._event_bus.publish(publications[0])

            elif publications:
                await self._event_bus.publish(tuple(publications))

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
    ) -> DiscordProfileAggregate | None:
        if command.discord_profile is None:
            return None

        key = StreamKey(
            aggregate_type=AggregateType.DISCORD_PROFILE,
            entity_id=command.user_id,
        )
        loaded = await self._load(key, DiscordProfileAggregate, command.observation_id)

        if loaded is None:
            return None

        profile, _ = loaded
        event = DiscordProfileEventFactory.from_observation(
            profile,
            self._observations.to_profile(observation),
            command.discord_profile,
            occurred_at=command.discord_profile_occurred_at,
        )
        profile.observe(event)

        return profile

    async def _save_changes(
        self,
        observation_id: UUID,
        member: GuildMemberAggregate,
        profile: DiscordProfileAggregate | None,
    ) -> tuple[list[DomainEvent], list[SequenceEntry]]:
        if profile is None:
            return await self._save(observation_id, member)

        streams = []
        profile_events = profile.pull_events()
        if profile_events:
            streams.append(
                StreamAppend(
                    events=profile_events, expected_version=profile.loaded_version
                )
            )

        member_events = member.pull_events()
        if member_events:
            streams.append(
                StreamAppend(
                    events=member_events, expected_version=member.loaded_version
                )
            )

        if not streams:
            return [], []

        entries = await self._event_store.save_batch(
            streams,
            observation_id=observation_id,
        )
        return member_events, entries
