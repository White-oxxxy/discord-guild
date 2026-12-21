from dataclasses import replace

import pytest

from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.event.member import GuildMemberJoinedDomainEvent
from src.domain.event_store.base import AggregateType, DomainEventTypeMap, StreamKey
from src.domain.event_store.exception import (
    EventNotRegisteredException,
    InvalidStreamKeyException,
)
from src.domain.values.base import CompositeValueObject
from src.domain.values.coverage.base import HistoryFamily


def test_global_profile_key_depends_only_on_user() -> None:
    profile = StreamKey(
        aggregate_type=AggregateType.DISCORD_PROFILE,
        entity_id="22",
    )
    member = StreamKey(
        aggregate_type=AggregateType.GUILD_MEMBER,
        guild_id="11",
        entity_id="22",
    )

    assert isinstance(profile, CompositeValueObject)
    assert profile.aggregate_type.value == "DiscordProfile"
    assert profile.guild_id is None
    assert profile == replace(profile, guild_id=None)
    assert profile != replace(profile, entity_id="33")
    assert profile != member


@pytest.mark.parametrize("guild_id", ["11", "", " "])
def test_global_profile_rejects_guild_id(guild_id: str) -> None:
    with pytest.raises(InvalidStreamKeyException):
        StreamKey(
            aggregate_type=AggregateType.DISCORD_PROFILE,
            guild_id=guild_id,
            entity_id="22",
        )


@pytest.mark.parametrize("entity_id", ["", " "])
def test_global_profile_requires_user_id(entity_id: str) -> None:
    with pytest.raises(InvalidStreamKeyException):
        StreamKey(
            aggregate_type=AggregateType.DISCORD_PROFILE,
            entity_id=entity_id,
        )


@pytest.mark.parametrize(
    ("aggregate_type", "entity_id"),
    [
        (AggregateType.GUILD_MEMBER, "22"),
        (AggregateType.MEMBER_EVIDENCE, "22"),
        (AggregateType.MEMBER_RECONCILIATION, "019bd291-3a00-7000-8000-000000000001"),
        (AggregateType.GUILD_MEMBER_AUDIT, "55"),
        (AggregateType.GUILD_ROLE, "33"),
        (AggregateType.GUILD_HISTORY_COVERAGE, HistoryFamily.MEMBERSHIP.value),
    ],
)
def test_stream_key_identity(
    aggregate_type: AggregateType,
    entity_id: str,
) -> None:
    key = StreamKey(
        aggregate_type=aggregate_type,
        guild_id="11",
        entity_id=entity_id,
    )

    assert key == replace(key)
    assert key != replace(key, guild_id="33")

    with pytest.raises(InvalidStreamKeyException):
        StreamKey(aggregate_type=aggregate_type, entity_id=entity_id)

    with pytest.raises(InvalidStreamKeyException):
        replace(key, guild_id="")

    with pytest.raises(InvalidStreamKeyException):
        replace(key, entity_id="")


def test_event_lookup_by_name_and_schema_version() -> None:
    types = DomainEventTypeMap()
    joined = GuildMemberJoinedDomainEvent
    coverage = GuildHistoryCoverageChangedDomainEvent

    types.register(joined.event_name, 1, joined)
    types.register(coverage.event_name, 1, coverage)

    assert types.get(joined.event_name, 1) is joined
    assert types.get(coverage.event_name, 1) is coverage
    assert (joined.event_name, 2) not in types

    with pytest.raises(EventNotRegisteredException) as caught:
        types.get(joined.event_name, 2)

    assert caught.value.event_name == joined.event_name
    assert caught.value.version == 2
