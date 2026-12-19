from dataclasses import replace
from datetime import timedelta
from unittest.mock import patch

import pytest

from src.domain.aggregates.exception import DifferentAggregatesEventsInStreamException
from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.aggregates.profile.exception import (
    InvalidProfileEventException,
    ProfileStreamMismatchException,
)
from src.domain.event.profile import (
    DiscordProfileChangedDomainEvent,
    DiscordProfileDiscoveredDomainEvent,
)
from src.domain.factories.profile import DiscordProfileEventFactory
from src.domain.policies.profile import ProfileObservationPolicy
from src.domain.validators.profile import ProfileHistoryValidator
from src.domain.values.profile.base import UNSET, DiscordProfile
from tests.factories.history import profile_observation


def test_profile_history_preserves_partial_updates_and_removals(
    profile: DiscordProfileAggregate,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = profile_observation(1)
    initial = DiscordProfile(
        username="alice",
        global_name="Alice",
        avatar_hash="a_old",
        is_bot=False,
    )
    discovered = DiscordProfileEventFactory.from_observation(profile, first, initial)

    profile.observe(discovered)
    profile.observe(discovered)

    assert isinstance(discovered, DiscordProfileDiscoveredDomainEvent)
    assert discovered.effective_at == first.observed_at
    assert profile.user_id == first.user_id
    assert profile.profile is not None
    assert profile.profile == initial
    assert profile.profile.banner_hash is UNSET

    second = profile_observation(5)
    changed_at = second.observed_at - timedelta(seconds=1)
    changed = DiscordProfileEventFactory.from_observation(
        profile,
        second,
        DiscordProfile(username="alice_2", avatar_hash="new", banner_hash="banner"),
        occurred_at=changed_at,
    )

    profile.observe(changed)

    assert isinstance(changed, DiscordProfileChangedDomainEvent)
    assert changed.effective_at == changed_at
    assert changed.profile.global_name is UNSET

    profile.observe(
        DiscordProfileEventFactory.from_observation(
            profile,
            profile_observation(6),
            DiscordProfile(global_name=None, avatar_hash=None, banner_hash=None),
        )
    )
    history = profile.pull_events()

    assert len(history) == 3
    assert profile.profile == DiscordProfile(
        username="alice_2",
        global_name=None,
        avatar_hash=None,
        banner_hash=None,
        is_bot=False,
    )

    monkeypatch.delattr(ProfileObservationPolicy, "accepts")

    assert DiscordProfileAggregate.rehydrate(history[:1]).profile == initial
    assert DiscordProfileAggregate.rehydrate(history[:2]).profile == replace(
        initial,
        username="alice_2",
        avatar_hash="new",
        banner_hash="banner",
    )

    restored = DiscordProfileAggregate.rehydrate(history[::-1])

    assert restored.profile == profile.profile
    assert restored.loaded_version == profile.current_version
    assert restored.pull_events() == []


def test_late_profile_observation_preserves_newer_fields(
    profile: DiscordProfileAggregate,
) -> None:
    profile.observe(
        DiscordProfileEventFactory.from_observation(
            profile,
            profile_observation(3),
            DiscordProfile(global_name="First", avatar_hash="old"),
        )
    )
    profile.observe(
        DiscordProfileEventFactory.from_observation(
            profile,
            profile_observation(9),
            DiscordProfile(avatar_hash=None),
        )
    )

    late = DiscordProfileEventFactory.from_observation(
        profile,
        profile_observation(12),
        DiscordProfile(global_name="Second", avatar_hash="intermediate"),
        occurred_at=profile_observation(6).observed_at,
    )
    profile.observe(late)

    assert profile.profile == DiscordProfile(global_name="Second", avatar_hash=None)

    history = profile.pull_events()
    restored = DiscordProfileAggregate.rehydrate(history)

    assert late in history
    assert restored.profile == profile.profile

    restored.observe(
        DiscordProfileEventFactory.from_observation(
            restored,
            profile_observation(8),
            DiscordProfile(avatar_hash="late"),
        )
    )

    assert restored.profile == profile.profile
    assert len(restored.pull_events()) == 1


def test_profile_stream_boundaries(
    profile: DiscordProfileAggregate,
) -> None:
    first = DiscordProfileEventFactory.from_observation(
        profile,
        profile_observation(1),
        DiscordProfile(username="alice"),
    )
    with patch.object(
        ProfileHistoryValidator,
        "validate_observation",
        wraps=ProfileHistoryValidator.validate_observation,
    ) as validate:
        profile.observe(first)
        validate.assert_called_once_with(profile, first)

    other = DiscordProfileEventFactory.from_observation(
        profile,
        profile_observation(2, user_id="33"),
        first.profile,
    )

    original_version = other.aggregate_version

    with pytest.raises(ProfileStreamMismatchException):
        profile.observe(other)

    assert other.aggregate_version == original_version

    duplicate = replace(
        other,
        observation=replace(
            other.observation, observation_id=first.observation.observation_id
        ),
    )

    with pytest.raises(ProfileStreamMismatchException):
        profile.observe(duplicate)

    with pytest.raises(DifferentAggregatesEventsInStreamException):
        profile.observe(replace(first, aggregate_id=profile.new_stream_id()))

    with pytest.raises(InvalidProfileEventException):
        DiscordProfileAggregate.rehydrate([other])

    with pytest.raises(ProfileStreamMismatchException):
        DiscordProfileAggregate.rehydrate(
            [first, replace(other, aggregate_version=first.aggregate_version.bump())]
        )

    assert profile.pull_events() == [first]


def test_newer_confirmation_protects_avatar_from_late_change(
    profile: DiscordProfileAggregate,
) -> None:
    for second, avatar in [(1, "original"), (5, "original"), (3, "temporary")]:
        profile.observe(
            DiscordProfileEventFactory.from_observation(
                profile,
                profile_observation(second),
                DiscordProfile(avatar_hash=avatar),
            )
        )

    history = profile.pull_events()

    assert len(history) == 3
    assert profile.profile == DiscordProfile(avatar_hash="original")
    assert DiscordProfileAggregate.rehydrate(history).profile == profile.profile
