from datetime import UTC, datetime, timedelta
from uuid import uuid4

from src.domain.entities.member import MemberFact
from src.domain.event.member import GuildMemberFactDomainEvent
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild_role.base import RoleKey, RoleObservation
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


def profile_observation(
    second: int,
    user_id: str = "22",
) -> ProfileObservation:
    return ProfileObservation(
        user_id=UserDiscordIdValue(user_id),
        observation_id=uuid4(),
        observed_at=datetime(2026, 12, 2, tzinfo=UTC) + timedelta(seconds=second),
        source=Source.GATEWAY,
        delivery=Delivery.LIVE,
    )


def observation(
    key: MemberKey,
    position: int,
) -> MemberObservation:
    return MemberObservation(
        key=key,
        position=position,
        observation_id=uuid4(),
        source=Source.GATEWAY,
        delivery=Delivery.LIVE,
        observed_at=datetime(2026, 12, 2, tzinfo=UTC) + timedelta(seconds=position),
    )


def roles(*ids: str) -> MemberRoles:
    return MemberRoles(ids=frozenset(RoleDiscordIdValue(role) for role in ids))


def fact(
    event: GuildMemberFactDomainEvent,
    *,
    joined_at: datetime | None = None,
) -> MemberFact:
    return MemberFact(
        id=EntityIdValue(event.id),
        origin=event,
        revision=1,
        occurred_at=event.occurred_at,
        joined_at=joined_at,
    )


def role_observation(
    key: RoleKey,
    position: int,
) -> RoleObservation:
    return RoleObservation(
        key=key,
        observation_id=uuid4(),
        stream_position=position,
        source=Source.GATEWAY,
        delivery=Delivery.LIVE,
        observed_at=datetime(2026, 12, 2, tzinfo=UTC) + timedelta(seconds=position),
    )
