from dataclasses import replace
from datetime import timedelta
from typing import Any
from uuid import UUID

import pytest

from src.domain.values.base import (
    BaseValueObject,
    CompositeValueObject,
    SimpleValueObject,
)
from src.domain.values.coverage.base import (
    CoverageKey,
    GapInterval,
    GapStatus,
    HistoryCheckpoint,
    HistoryFamily,
    HistoryGap,
)
from src.domain.values.coverage.exception import (
    IncompleteRestorationException,
    InvalidCoverageKeyException,
    InvalidCoverageWindowException,
    InvalidGapDetailsException,
    InvalidGapIntervalException,
    InvalidGapResumptionException,
    InvalidRemainingIntervalsException,
    MissingOpenIntervalException,
)
from src.domain.values.exception import (
    InvalidPositionException,
    InvalidTimestampException,
    InvalidUuidException,
)
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import MemberKey, MemberObservation, MemberRoles
from src.domain.values.member.exception import (
    InvalidMemberKeyException,
    InvalidMemberRolesException,
    InvalidObservationBoundsException,
    InvalidObservationOriginException,
)
from src.domain.values.role import RoleDiscordIdValue
from src.domain.values.user import UserDiscordIdValue
from tests.factories.history import observation


@pytest.mark.parametrize("value", ["0", "01", "-1", "1.1", " 2", "١٢", str(2**64)])
def test_invalid_discord_id_in_history(
    value: str,
    member_key: MemberKey,
) -> None:
    with pytest.raises(InvalidMemberKeyException):
        replace(member_key, guild_id=GuildDiscordIdValue(value))

    with pytest.raises(InvalidMemberKeyException):
        replace(member_key, user_id=UserDiscordIdValue(value))

    with pytest.raises(InvalidMemberRolesException):
        MemberRoles(ids=frozenset({RoleDiscordIdValue(value)}))

    with pytest.raises(InvalidCoverageKeyException):
        CoverageKey(
            guild_id=GuildDiscordIdValue(value),
            family=HistoryFamily.MEMBERSHIP,
        )


def test_value_contracts() -> None:
    assert issubclass(CompositeValueObject, BaseValueObject)
    assert issubclass(GuildDiscordIdValue, SimpleValueObject)
    assert GuildDiscordIdValue(str(2**64 - 1)).value == str(2**64 - 1)

    for cls in (
        MemberKey,
        MemberObservation,
        MemberRoles,
        CoverageKey,
        HistoryCheckpoint,
        HistoryGap,
        GapInterval,
    ):
        assert issubclass(cls, CompositeValueObject)


def test_invalid_components(member_key: MemberKey) -> None:
    wrong: Any = UserDiscordIdValue("22")

    with pytest.raises(InvalidMemberRolesException):
        MemberRoles(ids=frozenset({wrong}))

    with pytest.raises(InvalidMemberKeyException):
        MemberKey(guild_id=wrong, user_id=wrong)

    valid = observation(member_key, 1)

    with pytest.raises(InvalidPositionException):
        replace(valid, position=0)

    with pytest.raises(InvalidUuidException):
        replace(valid, observation_id=UUID(int=0))

    with pytest.raises(InvalidTimestampException):
        replace(valid, observed_at=valid.observed_at.replace(tzinfo=None))

    with pytest.raises(InvalidObservationBoundsException):
        replace(
            valid,
            last_confirmed_at=valid.observed_at,
            first_conflicting_at=valid.observed_at - timedelta(seconds=1),
        )


def test_observation_origin_and_bounds(member_key: MemberKey) -> None:
    valid = observation(member_key, 1)
    wrong: Any = "gateway"

    with pytest.raises(InvalidObservationOriginException):
        replace(valid, source=wrong)

    with pytest.raises(InvalidObservationOriginException):
        replace(valid, delivery=wrong)

    with pytest.raises(InvalidMemberKeyException):
        replace(valid, key=wrong)

    point = valid.observed_at
    same = replace(valid, last_confirmed_at=point, first_conflicting_at=point)

    assert same.last_confirmed_at == same.first_conflicting_at == point


def test_coverage_key_and_checkpoint(checkpoint: HistoryCheckpoint) -> None:
    wrong: Any = "membership"

    with pytest.raises(InvalidCoverageKeyException):
        CoverageKey(guild_id=GuildDiscordIdValue("11"), family=wrong)

    start = checkpoint.tracking_started_at
    initial = replace(checkpoint, stream_position=0, checked_through_at=start)

    assert initial.stream_position == 0

    with pytest.raises(InvalidPositionException):
        replace(initial, stream_position=-1)

    with pytest.raises(InvalidCoverageWindowException):
        replace(initial, checked_through_at=start - timedelta(seconds=1))


def test_gap_details_and_resumption(gap: HistoryGap) -> None:
    with pytest.raises(InvalidGapDetailsException):
        replace(gap, reason="  ")

    with pytest.raises(InvalidGapResumptionException):
        replace(gap, resumed_at=gap.opened_at - timedelta(seconds=1))

    wrong: Any = list(gap.remaining)

    with pytest.raises(InvalidRemainingIntervalsException):
        replace(gap, remaining=wrong)

    with pytest.raises(InvalidRemainingIntervalsException):
        replace(gap, remaining=(wrong,))


def test_invalid_gaps(gap: HistoryGap) -> None:
    start = gap.opened_at
    end = start + timedelta(seconds=2)
    bounded = GapInterval(start_at=start, end_at=end)

    with pytest.raises(InvalidGapIntervalException):
        GapInterval(start_at=end, end_at=start)

    with pytest.raises(IncompleteRestorationException):
        replace(gap, status=GapStatus.RESTORED, resumed_at=end)

    with pytest.raises(IncompleteRestorationException):
        replace(gap, status=GapStatus.RESTORED, remaining=())

    with pytest.raises(InvalidRemainingIntervalsException):
        replace(gap, remaining=())

    with pytest.raises(InvalidRemainingIntervalsException):
        replace(gap, remaining=(bounded, bounded), resumed_at=end)

    with pytest.raises(MissingOpenIntervalException):
        replace(gap, remaining=(bounded,))

    with pytest.raises(InvalidRemainingIntervalsException):
        replace(gap, resumed_at=end)
