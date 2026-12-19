from dataclasses import replace
from typing import Any
from uuid import UUID

import pytest

from src.domain.values.base import CompositeValueObject
from src.domain.values.exception import InvalidTimestampException, InvalidUuidException
from src.domain.values.profile.base import (
    UNSET,
    DiscordProfile,
    MemberProfile,
    ProfileObservation,
)
from src.domain.values.profile.exception import (
    InvalidProfileFieldsException,
    InvalidProfileObservationException,
)
from tests.factories.history import profile_observation


def test_profile_fields_distinguish_unknown_and_cleared() -> None:
    for cls in (DiscordProfile, MemberProfile, ProfileObservation):
        assert issubclass(cls, CompositeValueObject)

    assert DiscordProfile(is_bot=False).avatar_hash is UNSET
    assert DiscordProfile(avatar_hash=None).avatar_hash is None
    assert MemberProfile(nickname=None).nickname is None

    with pytest.raises(InvalidProfileFieldsException):
        DiscordProfile()

    with pytest.raises(InvalidProfileFieldsException):
        MemberProfile()


@pytest.mark.parametrize("invalid", ["", "  ", 42, False])
def test_invalid_profile_text(invalid: Any) -> None:
    with pytest.raises(InvalidProfileFieldsException):
        DiscordProfile(username=invalid)

    with pytest.raises(InvalidProfileFieldsException):
        DiscordProfile(avatar_hash=invalid)

    with pytest.raises(InvalidProfileFieldsException):
        MemberProfile(nickname=invalid)


def test_invalid_profile_observation() -> None:
    with pytest.raises(InvalidProfileObservationException):
        profile_observation(1, user_id="0")

    valid = profile_observation(1)

    with pytest.raises(InvalidUuidException):
        replace(valid, observation_id=UUID(int=0))

    with pytest.raises(InvalidTimestampException):
        replace(valid, observed_at=valid.observed_at.replace(tzinfo=None))

    wrong: Any = 1

    with pytest.raises(InvalidProfileFieldsException):
        DiscordProfile(is_bot=wrong)
