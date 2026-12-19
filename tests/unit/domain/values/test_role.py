from dataclasses import replace
from datetime import timedelta
from uuid import UUID

import pytest

from src.domain.values.base import CompositeValueObject
from src.domain.values.exception import (
    InvalidPositionException,
    InvalidTimestampException,
    InvalidUuidException,
)
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.guild_role.base import RoleDetails, RoleKey
from src.domain.values.guild_role.exception import (
    InvalidRoleDetailsException,
    InvalidRoleKeyException,
    InvalidRoleObservationException,
)
from src.domain.values.role import RoleDiscordIdValue
from tests.factories.history import role_observation


def test_role_key_requires_discord_ids(role_key: RoleKey) -> None:
    assert isinstance(role_key, CompositeValueObject)

    with pytest.raises(InvalidRoleKeyException):
        replace(role_key, guild_id=GuildDiscordIdValue("0"))

    with pytest.raises(InvalidRoleKeyException):
        replace(role_key, role_id=RoleDiscordIdValue(str(2**64)))


def test_role_details_preserve_unknown_fields_and_large_permissions() -> None:
    details = RoleDetails(name="Moderators", position=0)

    assert isinstance(details, CompositeValueObject)
    assert details.color is None
    assert details.permissions is None
    assert details != replace(details, color=0, permissions=0)
    assert "Moderators" not in repr(details)

    full = replace(details, position=2**32 - 1, color=0xFFFFFF, permissions=2**70)
    assert full.permissions == 2**70


@pytest.mark.parametrize(
    ("name", "position", "color", "permissions"),
    [
        (" ", 0, None, None),
        ("Role", -1, None, None),
        ("Role", 2**32, None, None),
        ("Role", False, None, None),
        ("Role", 0, -1, None),
        ("Role", 0, 0x1000000, None),
        ("Role", 0, True, None),
        ("Role", 0, None, -1),
        ("Role", 0, None, False),
    ],
)
def test_invalid_role_details(
    name: str,
    position: int,
    color: int | None,
    permissions: int | None,
) -> None:
    with pytest.raises(InvalidRoleDetailsException):
        RoleDetails(name=name, position=position, color=color, permissions=permissions)


def test_role_observation_origin_and_time(role_key: RoleKey) -> None:
    observation = role_observation(role_key, 1)
    observed_at = observation.observed_at

    with pytest.raises(InvalidPositionException):
        replace(observation, stream_position=0)

    with pytest.raises(InvalidUuidException):
        replace(observation, observation_id=UUID(int=0))

    with pytest.raises(InvalidTimestampException):
        replace(observation, observed_at=observed_at.replace(tzinfo=None))

    with pytest.raises(InvalidRoleObservationException):
        replace(observation, occurred_at=observed_at + timedelta(seconds=1))
