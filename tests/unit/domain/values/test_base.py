from typing import Any
from uuid import uuid4

import pytest

from src.domain.values.aggregate import AggregateVersion
from src.domain.values.discord_id import DiscordIdValue
from src.domain.values.entity import EntityIdValue
from src.domain.values.exception import (
    EmptyValueException,
    InvalidNumberTypeException,
    InvalidValueTypeException,
    NotPositiveNumberException,
    NumberIsntIntegerException,
)
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.role import RoleDiscordIdValue
from src.domain.values.user import UserDiscordIdValue


@pytest.mark.parametrize(
    "kind",
    [
        GuildDiscordIdValue,
        RoleDiscordIdValue,
        UserDiscordIdValue,
    ],
)
def test_identifiers_are_non_blank_strings(kind: type[DiscordIdValue]) -> None:
    assert kind(_value="18446744073709551615").value == "18446744073709551615"

    for value in ("", "   "):
        with pytest.raises(EmptyValueException):
            kind(_value=value)

    number: Any = 42

    with pytest.raises(InvalidValueTypeException):
        kind(_value=number)


def test_identifier_types_have_distinct_identity() -> None:
    values = {
        UserDiscordIdValue("1"),
        RoleDiscordIdValue("1"),
        GuildDiscordIdValue("1"),
    }

    assert len(values) == 3
    assert UserDiscordIdValue("1") in values
    assert UserDiscordIdValue("1") != "1"


def test_entity_id_requires_uuid() -> None:
    identifier = uuid4()

    assert EntityIdValue(identifier).value == identifier

    text: Any = str(identifier)

    with pytest.raises(InvalidValueTypeException):
        EntityIdValue(text)


def test_version_is_a_non_negative_integer() -> None:
    initial = AggregateVersion.initial()

    assert initial.value == 0
    assert initial < initial.bump() == AggregateVersion(1)
    assert len({initial, AggregateVersion(0)}) == 1

    for value in (True, False):
        with pytest.raises(NumberIsntIntegerException):
            AggregateVersion(value)

    fractional: Any = 0.1

    with pytest.raises(NumberIsntIntegerException):
        AggregateVersion(fractional)

    with pytest.raises(NotPositiveNumberException):
        AggregateVersion(-1)

    text: Any = "1"

    with pytest.raises(InvalidNumberTypeException):
        AggregateVersion(text)
