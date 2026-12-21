from dataclasses import dataclass
from datetime import datetime

from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    ObservationIdentityConflictException,
)
from src.application.command.member.validator import MemberCommandValidator
from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDiscoveredDomainEvent,
    GuildMemberDomainEvent,
    GuildMemberLeftDomainEvent,
    GuildMemberProfileChangedDomainEvent,
    MemberFactCorrectedDomainEvent,
    MemberFactRevisionDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberFactTimeRevokedDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipCorrectedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.event.profile import DiscordProfileDomainEvent
from src.domain.event_store.base import AggregateType, EventStore, StreamKey


@dataclass(
    slots=True,
    kw_only=True,
)
class LateMemberResolver:
    _event_store: EventStore
    _positions: DirectoryPositionReader
    _validator: MemberCommandValidator

    async def resolve(
        self,
        command: ObserveGuildMemberCommand,
        history: list[DomainEvent],
    ) -> GuildMemberAggregate | None:
        match command.action:
            case "add":
                earlier = await self._reconcile_add(command, history)

            case "snapshot" | "update":
                earlier = self._before_position(history, command.stream_position)

            case _:
                raise ObservationIdentityConflictException()

        member = GuildMemberAggregate.rehydrate(earlier)

        if member.membership_id is None:
            raise ObservationIdentityConflictException()

        if any(
            event.membership_id == member.membership_id
            for event in history
            if isinstance(event, MembershipRetractedDomainEvent)
        ):
            raise ObservationIdentityConflictException()

        if command.role_ids is not None:
            self._validator.validate_roles(member, command.role_ids, earlier, history)

        effective_at = command.observed_at

        if command.action == "add" and member.opened_at is not None:
            effective_at = member.opened_at

        if command.member_profile is not None:
            self._validator.validate_profile(
                command.member_profile,
                (
                    (event.effective_at, event.profile)
                    for event in earlier
                    if isinstance(event, GuildMemberProfileChangedDomainEvent)
                    and event.membership_id == member.membership_id
                ),
                command.member_profile_occurred_at or effective_at,
            )

        await self._validate_discord_profile(command, effective_at)

        if command.joined_at is None:
            return None

        joined_at = member.joined_at

        for event in reversed(history):
            if (
                not isinstance(event, MemberFactRevisionDomainEvent)
                or event.fact_id != member.membership_id
            ):
                continue

            if isinstance(event, MemberFactTimeRevokedDomainEvent):
                raise ObservationIdentityConflictException()

            if isinstance(
                event,
                (MemberFactTimeConfirmedDomainEvent, MembershipCorrectedDomainEvent),
            ):
                joined_at = event.occurred_at
                break

        if command.joined_at == joined_at:
            return None

        if joined_at is not None:
            raise ObservationIdentityConflictException()

        return member

    async def _reconcile_add(
        self,
        command: ObserveGuildMemberCommand,
        history: list[DomainEvent],
    ) -> list[DomainEvent]:
        if command.joined_at is None:
            raise ObservationIdentityConflictException()

        times = {}

        for revision in history:
            if isinstance(
                revision,
                (MemberFactTimeConfirmedDomainEvent, MembershipCorrectedDomainEvent),
            ):
                times[revision.fact_id] = revision.occurred_at

            elif isinstance(revision, MemberFactTimeRevokedDomainEvent):
                times[revision.fact_id] = None

        withdrawn = {
            event.fact_id
            for event in history
            if isinstance(event, MembershipRetractedDomainEvent)
        }

        for index, event in enumerate(history):
            if isinstance(event, MemberFactRevisionDomainEvent):
                continue

            if not isinstance(event, GuildMemberDomainEvent):
                raise ObservationIdentityConflictException()

            if event.observation.position < command.stream_position:
                if (
                    isinstance(event, GuildMemberLeftDomainEvent)
                    and event.id not in withdrawn
                    and command.joined_at
                    <= (
                        times.get(event.id, event.effective_at)
                        or event.observation.observed_at
                    )
                ):
                    raise ObservationIdentityConflictException()

                continue

            if (
                not isinstance(event, GuildMemberDiscoveredDomainEvent)
                or event.observation.observed_at < command.observed_at
                or not await self._positions.clear_member_interval(
                    command.guild_id,
                    command.user_id,
                    after=command.stream_position,
                    before=event.observation.position,
                )
            ):
                raise ObservationIdentityConflictException()

            end = index + 1

            while end < len(history):
                following = history[end]

                if not isinstance(following, GuildMemberDomainEvent) or (
                    following.observation != event.observation
                ):
                    break

                end += 1

            return history[:end]

        raise ObservationIdentityConflictException()

    async def _validate_discord_profile(
        self,
        command: ObserveGuildMemberCommand,
        effective_at: datetime,
    ) -> None:
        if command.discord_profile is None:
            return

        key = StreamKey(
            aggregate_type=AggregateType.DISCORD_PROFILE,
            entity_id=command.user_id,
        )
        stream = await self._event_store.find_stream(key)

        if stream is None:
            raise ObservationIdentityConflictException()

        profile_history = await self._event_store.load(stream)
        self._validator.validate_profile(
            command.discord_profile,
            (
                (event.effective_at, event.profile)
                for event in profile_history
                if isinstance(event, DiscordProfileDomainEvent)
            ),
            command.discord_profile_occurred_at or effective_at,
        )

    @staticmethod
    def _before_position(
        history: list[DomainEvent],
        position: int,
    ) -> list[DomainEvent]:
        earlier: list[DomainEvent] = []

        for event in history:
            if not isinstance(event, GuildMemberDomainEvent):
                raise ObservationIdentityConflictException()

            if event.observation.position >= position and not isinstance(
                event,
                (
                    MemberFactCorrectedDomainEvent,
                    MemberFactTimeRevokedDomainEvent,
                    MembershipRetractedDomainEvent,
                    MemberRoleRetractedDomainEvent,
                ),
            ):
                break

            earlier.append(event)

        if not earlier:
            raise ObservationIdentityConflictException()

        return earlier
