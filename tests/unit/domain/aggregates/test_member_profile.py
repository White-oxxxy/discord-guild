from dataclasses import replace
from typing import Any

import pytest

from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member.exception import (
    InvalidMemberEventException,
    MembershipConflictException,
)
from src.domain.event.member import GuildMemberProfileChangedDomainEvent
from src.domain.factories.member import MemberEventFactory
from src.domain.values.member.base import MemberKey
from src.domain.values.profile.base import DiscordProfile, MemberProfile
from tests.factories.history import observation, roles


def test_member_profile_shares_observation_with_join_and_roles(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    first = observation(member_key, 1)
    initial = MemberProfile(nickname="Alice", avatar_hash="old", banner_hash="banner")

    for event in MemberEventFactory.from_observation(
        member,
        first,
        joined=True,
        roles=roles("33"),
        profile=initial,
    ):
        member.observe(event)

    opening = member.pull_events()
    profile_event = opening[-1]

    assert len(opening) == 3
    assert isinstance(profile_event, GuildMemberProfileChangedDomainEvent)
    assert profile_event.membership_id == opening[0].id
    assert profile_event.effective_at == first.observed_at
    assert member.profile == initial
    assert member.roles == roles("33")

    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 2),
        joined=False,
        profile=MemberProfile(nickname="Ali", avatar_hash=None),
    ):
        member.observe(event)

    history = [*opening, *member.pull_events()]

    assert len(history) == 4
    assert member.profile == replace(initial, nickname="Ali", avatar_hash=None)
    assert member.roles == roles("33")
    assert GuildMemberAggregate.rehydrate(opening).profile == initial

    restored = GuildMemberAggregate.rehydrate(history)

    assert restored.profile == member.profile
    assert restored.pull_events() == []


def test_profile_does_not_cross_membership_periods(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 1),
        joined=True,
        profile=MemberProfile(nickname="old", avatar_hash="old"),
    ):
        member.observe(event)

    opening, old_profile = member.pull_events()
    assert isinstance(old_profile, GuildMemberProfileChangedDomainEvent)

    for event in MemberEventFactory.departure(
        member,
        observation(member_key, 2),
        opening.id,
    ):
        member.observe(event)

    assert member.profile is None

    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 3),
        joined=True,
        profile=MemberProfile(nickname="new"),
    ):
        member.observe(event)

    with pytest.raises(MembershipConflictException):
        member.observe(replace(old_profile, observation=observation(member_key, 4)))

    history = [opening, old_profile, *member.pull_events()]
    restored = GuildMemberAggregate.rehydrate(history)

    assert member.profile == MemberProfile(nickname="new")
    assert restored.profile == member.profile
    assert restored.membership_id != opening.id
    assert restored.pull_events() == []


def test_member_profile_observation_preserves_field_times(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    first = observation(member_key, 1)
    later = observation(member_key, 5)
    update = observation(member_key, 6)

    for event in MemberEventFactory.from_observation(
        member,
        first,
        joined=True,
        profile=MemberProfile(nickname="first", avatar_hash="old"),
    ):
        member.observe(event)

    for event in MemberEventFactory.from_observation(
        member,
        later,
        joined=False,
        profile=MemberProfile(nickname=None),
    ):
        member.observe(event)

    fields = MemberProfile(nickname="late", avatar_hash="new")
    (changed,) = MemberEventFactory.from_observation(
        member,
        update,
        joined=False,
        profile=fields,
        profile_occurred_at=observation(member_key, 3).observed_at,
    )
    assert isinstance(changed, GuildMemberProfileChangedDomainEvent)

    wrong: Any = DiscordProfile(username="global")

    with pytest.raises(InvalidMemberEventException):
        member.observe(replace(changed, profile=wrong))

    member.observe(changed)
    member.observe(changed)

    assert member.profile == MemberProfile(nickname=None, avatar_hash="new")
    assert not MemberEventFactory.from_observation(
        member,
        update,
        joined=False,
        profile=fields,
    )

    history = member.pull_events()

    assert len(history) == 4
    assert GuildMemberAggregate.rehydrate(history).profile == member.profile
