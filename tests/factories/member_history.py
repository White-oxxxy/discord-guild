from datetime import UTC, datetime, timedelta
from uuid import uuid4

from src.application.dto.history import MemberRoleRevision, MembershipRevision
from src.domain.event.member import (
    GuildMemberDiscoveredDomainEvent,
    GuildMemberFactDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
)
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.domain.values.member.base import Delivery, MemberKey, Source
from tests.factories.history import observation


def make_history_row() -> dict[str, object]:
    observed_at = datetime.now(UTC)
    fact_id = uuid4()

    return {
        "guild_id": "11",
        "user_id": "22",
        "membership_id": fact_id,
        "fact_id": fact_id,
        "revision": 1,
        "stream_position": 1,
        "event_id": uuid4(),
        "event_type": "guild.membership.recorded",
        "event_version": 1,
        "aggregate_id": uuid4(),
        "aggregate_type": "GuildMember",
        "aggregate_version": 1,
        "source_context": "GuildDirectory",
        "observation_id": uuid4(),
        "source": "gateway",
        "delivery": "live",
        "supporting_observation_ids": [],
        "observed_at": observed_at,
        "recorded_at": observed_at,
        "action": "joined",
        "retracted": False,
    }


def make_membership_revision() -> MembershipRevision:
    observed_at = datetime.now(UTC)
    fact_id = uuid4()

    return MembershipRevision(
        guild_id="11",
        user_id="22",
        membership_id=fact_id,
        fact_id=fact_id,
        revision=1,
        stream_position=1,
        event_id=uuid4(),
        event_version=1,
        aggregate_id=uuid4(),
        aggregate_version=1,
        observation_id=uuid4(),
        source=Source.GATEWAY,
        delivery=Delivery.LIVE,
        observed_at=observed_at,
        recorded_at=observed_at,
        action="joined",
    )


def make_role_revision(member: MembershipRevision) -> MemberRoleRevision:
    return MemberRoleRevision(
        guild_id=member.guild_id,
        user_id=member.user_id,
        membership_id=member.membership_id,
        role_id="33",
        fact_id=uuid4(),
        revision=1,
        stream_position=member.stream_position + 1,
        event_id=uuid4(),
        event_version=1,
        aggregate_id=member.aggregate_id,
        aggregate_version=member.aggregate_version + 1,
        observation_id=uuid4(),
        source=Source.RECONCILIATION,
        delivery=Delivery.IMPORT,
        observed_at=member.observed_at,
        recorded_at=member.recorded_at,
        action="initial",
    )


def make_discovery(key: MemberKey) -> GuildMemberDiscoveredDomainEvent:
    return GuildMemberDiscoveredDomainEvent(
        aggregate_id=EntityIdValue(uuid4()),
        aggregate_version=AggregateVersion(1),
        observation=observation(key, 1),
    )


def make_confirmation(
    origin: GuildMemberFactDomainEvent,
    revision: int = 2,
) -> MemberFactTimeConfirmedDomainEvent:
    return MemberFactTimeConfirmedDomainEvent(
        aggregate_id=origin.aggregate_id,
        aggregate_version=AggregateVersion(
            origin.aggregate_version.value + revision - 1
        ),
        membership_id=origin.membership_id,
        observation=observation(origin.observation.key, revision),
        fact_id=origin.id,
        revision=revision,
        occurred_at=origin.observation.observed_at - timedelta(seconds=revision),
    )
