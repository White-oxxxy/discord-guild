from collections.abc import Iterable
from dataclasses import fields
from datetime import datetime

from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    ObservationIdentityConflictException,
)
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDomainEvent,
    GuildMemberProfileChangedDomainEvent,
)
from src.domain.event.profile import DiscordProfileDomainEvent
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.policies.profile import ProfileUpdatePolicy
from src.domain.values.profile.base import UNSET, DiscordProfile, MemberProfile


def _validate_profile[Profile: (MemberProfile, DiscordProfile)](
    incoming: Profile,
    events: Iterable[tuple[datetime, Profile]],
    effective_at: datetime,
) -> None:
    current: Profile | None = None
    versions: dict[str, datetime] = {}

    for timestamp, profile in events:
        if timestamp <= effective_at:
            current, versions = ProfileUpdatePolicy.merge(
                current, profile, versions, timestamp
            )

    if current is None:
        raise ObservationIdentityConflictException()

    for field in fields(incoming):
        value = getattr(incoming, field.name)

        if value is not UNSET and value != getattr(current, field.name):
            raise ObservationIdentityConflictException()


async def validate_late_member(
    command: ObserveGuildMemberCommand,
    history: list[DomainEvent],
    store: EventStore,
) -> None:
    if command.action not in ("snapshot", "update"):
        raise ObservationIdentityConflictException()

    earlier: list[DomainEvent] = [
        event
        for event in history
        if isinstance(event, GuildMemberDomainEvent)
        and event.observation.position < command.stream_position
    ]

    if not earlier:
        raise ObservationIdentityConflictException()

    member = GuildMemberAggregate.rehydrate(earlier)

    if member.membership_id is None:
        raise ObservationIdentityConflictException()

    if command.joined_at is not None and command.joined_at != member.joined_at:
        raise ObservationIdentityConflictException()

    if command.role_ids is not None and (
        member.roles is None
        or {role.value for role in member.roles.ids} != set(command.role_ids)
    ):
        raise ObservationIdentityConflictException()

    if command.member_profile is not None:
        _validate_profile(
            command.member_profile,
            (
                (event.effective_at, event.profile)
                for event in earlier
                if isinstance(event, GuildMemberProfileChangedDomainEvent)
                and event.membership_id == member.membership_id
            ),
            command.member_profile_occurred_at or command.observed_at,
        )

    if command.discord_profile is None:
        return

    key = StreamKey(
        aggregate_type=AggregateType.DISCORD_PROFILE,
        entity_id=command.user_id,
    )
    stream = await store.find_stream(key)

    if stream is None:
        raise ObservationIdentityConflictException()

    profile_history = await store.load(stream)
    _validate_profile(
        command.discord_profile,
        (
            (event.effective_at, event.profile)
            for event in profile_history
            if isinstance(event, DiscordProfileDomainEvent)
        ),
        command.discord_profile_occurred_at or command.observed_at,
    )
