from dataclasses import replace
from typing import Any

import pytest

from src.domain.aggregates.base import Aggregate
from src.domain.aggregates.coverage.base import GuildHistoryCoverageAggregate
from src.domain.aggregates.coverage.exception import (
    InvalidCoverageEventException,
)
from src.domain.aggregates.exception import (
    EventsVersionArentConsecutiveException,
    InvalidFisrtEventVersionException,
)
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member.exception import InvalidRoleChangeException
from src.domain.entities.base import TimestampEntity
from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.event.member import (
    GuildMemberJoinedDomainEvent,
    MemberRoleAssignedDomainEvent,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.policies.member import MemberObservationPolicy
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.domain.values.event import DomainEventType
from src.domain.values.member.base import MemberKey
from src.domain.values.role import RoleDiscordIdValue
from tests.factories.history import observation, roles


def test_version_and_event_metadata(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    assert isinstance(member, TimestampEntity)
    assert isinstance(member, Aggregate)
    assert isinstance(member.get_id, EntityIdValue)
    assert member.current_version == member.loaded_version == AggregateVersion.initial()

    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 1),
        joined=True,
        roles=roles("33"),
    ):
        member.observe(event)

    opening, role = member.pull_events()

    assert opening.type == DomainEventType("guild.member.joined")
    assert role.type == DomainEventType("guild.member.role_discovered")
    assert role.version == opening.version == 1
    assert role.aggregate_id == opening.aggregate_id == member.id
    assert opening.aggregate_version == AggregateVersion(1)
    assert role.aggregate_version == member.current_version == AggregateVersion(2)
    assert member.loaded_version == AggregateVersion.initial()
    assert member.pull_events() == []


def test_rehydration_skips_admission_policy(
    member_key: MemberKey,
    member: GuildMemberAggregate,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 1),
        joined=True,
        roles=roles("33"),
    ):
        member.observe(event)

    history = member.pull_events()

    with monkeypatch.context() as patch:
        patch.delattr(MemberObservationPolicy, "accepts")
        restored = GuildMemberAggregate.rehydrate(history)

    assert restored.id == member.id
    assert restored.get_created_time == history[0].created_at
    assert restored.get_updated_time == history[1].created_at
    assert restored.loaded_version == restored.current_version == AggregateVersion(2)
    assert restored.pull_events() == []

    period = restored.membership_id
    assert period is not None

    for event in MemberEventFactory.departure(
        restored,
        observation(member_key, 5),
        period,
    ):
        restored.observe(event)

    assert [event.aggregate_version.value for event in restored.pull_events()] == [3, 4]
    assert restored.loaded_version == AggregateVersion(2)


def test_invalid_role_is_rejected_by_history_validator(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 1),
        joined=True,
        roles=roles(),
    ):
        member.observe(event)

    opening, baseline = member.pull_events()
    assert isinstance(opening, GuildMemberJoinedDomainEvent)

    invalid_id: Any = "33"
    event = MemberRoleAssignedDomainEvent(
        aggregate_id=member.id,
        aggregate_version=AggregateVersion(3),
        observation=observation(member_key, 2),
        membership_id=opening.id,
        role_id=invalid_id,
    )

    with pytest.raises(InvalidRoleChangeException):
        GuildMemberAggregate.rehydrate([opening, baseline, event])

    valid = replace(event, role_id=RoleDiscordIdValue("33"))

    assert GuildMemberAggregate.rehydrate([opening, baseline, valid]).roles == roles(
        "33"
    )


def test_coverage_validation_on_entry_and_replay(
    coverage: GuildHistoryCoverageAggregate,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
) -> None:
    invalid: Any = None
    event = replace(
        coverage_event,
        checkpoint=invalid,
        aggregate_version=AggregateVersion(1),
    )

    with pytest.raises(InvalidCoverageEventException):
        coverage.observe(event)

    with pytest.raises(InvalidCoverageEventException):
        GuildHistoryCoverageAggregate.rehydrate([event])

    assert coverage.current_version == AggregateVersion.initial()
    assert coverage.key is None and coverage.checkpoint is None
    assert coverage.pull_events() == []

    coverage.observe(coverage_event)

    assert coverage.current_version == AggregateVersion(1)


def test_reject_duplicate_aggregate_version(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 1),
        joined=True,
        roles=roles(),
    ):
        member.observe(event)

    first, second = member.pull_events()
    second.aggregate_version = first.aggregate_version

    with pytest.raises(EventsVersionArentConsecutiveException):
        GuildMemberAggregate.rehydrate([first, second])


@pytest.mark.parametrize("start", [0, 1])
def test_replay_orders_events_by_version(
    member_key: MemberKey,
    start: int,
) -> None:
    member = GuildMemberAggregate(id=GuildMemberAggregate.new_stream_id())

    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 1),
        joined=True,
        roles=roles("33"),
    ):
        member.observe(event)

    first, second = member.pull_events()
    first.aggregate_version = AggregateVersion(start)
    second.aggregate_version = AggregateVersion(start + 1)

    restored = GuildMemberAggregate.rehydrate([second, first])

    assert restored.key == member_key
    assert restored.roles == roles("33")
    assert restored.membership_id == first.id
    assert (
        restored.loaded_version
        == restored.current_version
        == AggregateVersion(start + 1)
    )
    assert restored.pull_events() == []

    with pytest.raises(InvalidFisrtEventVersionException):
        GuildMemberAggregate.rehydrate(
            [replace(second, aggregate_version=AggregateVersion(2))]
        )
