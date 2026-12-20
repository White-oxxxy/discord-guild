from dataclasses import replace
from datetime import timedelta

import pytest

from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.dto.history import MemberRoleRevision, MembershipRevision
from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    GuildMemberDiscoveredDomainEvent,
    GuildMemberFactDomainEvent,
    GuildMemberJoinedDomainEvent,
    GuildMemberLeftDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDeletedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.event_store.base import MEMBER_HISTORY, SequenceEntry
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.uuid7 import uuid7_native
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.base import MemberKey
from tests.factories.events import make_event
from tests.factories.member_history import make_confirmation, make_discovery


def _entry(event: DomainEvent, position: int) -> SequenceEntry:
    return SequenceEntry(
        id=uuid7_native(),
        sequence_name=MEMBER_HISTORY,
        sequence_key="11",
        position=position,
        recorded_at=event.created_at,
        event=event,
    )


@pytest.mark.parametrize(
    ("event_type", "action"),
    [
        (GuildMemberDiscoveredDomainEvent, "discovered"),
        (GuildMemberJoinedDomainEvent, "joined"),
        (GuildMemberLeftDomainEvent, "left"),
        (MemberRoleDiscoveredDomainEvent, "initial"),
        (MemberRoleAssignedDomainEvent, "assigned"),
        (MemberRoleRemovedDomainEvent, "removed"),
        (MemberRoleDeletedDomainEvent, "role_deleted"),
        (MemberRoleEndedWithMembershipDomainEvent, "membership_ended"),
    ],
)
def test_first_revision(
    event_type: type[GuildMemberFactDomainEvent],
    action: str,
) -> None:
    event = make_event(event_type)
    assert isinstance(event, GuildMemberFactDomainEvent)
    event.aggregate_version = AggregateVersion(5)
    observed_at = event.observation.observed_at
    event.observation = replace(
        event.observation,
        last_confirmed_at=observed_at - timedelta(minutes=5),
        first_conflicting_at=observed_at,
    )

    entry = _entry(event, 42)
    revision = MemberHistoryFactoryV1.from_entry(entry)

    assert revision == MemberHistoryFactoryV1.from_entry(entry)
    assert revision.event_id == entry.id
    assert revision.recorded_at == entry.recorded_at

    assert revision.action == action
    assert revision.membership_id == event.membership_id
    assert revision.fact_id == event.id
    assert revision.event_id != event.id
    assert revision.event_version == revision.revision == 1
    assert revision.aggregate_id == event.aggregate_id.value
    assert revision.aggregate_version == 5
    assert revision.stream_position == 42
    assert revision.observation_id == event.observation.observation_id
    assert revision.observed_at == observed_at
    assert revision.occurred_at is None
    assert revision.last_confirmed_at == event.observation.last_confirmed_at
    assert revision.first_conflicting_at == event.observation.first_conflicting_at

    if isinstance(event, MemberRoleDomainEvent):
        assert isinstance(revision, MemberRoleRevision)
        assert revision.role_id == event.role_id.value
    else:
        assert isinstance(revision, MembershipRevision)


def test_discovery_becomes_confirmed_join(member_key: MemberKey) -> None:
    discovered = make_discovery(member_key)
    confirmation = make_confirmation(discovered)
    first = MemberHistoryFactoryV1.from_entry(_entry(discovered, 1))
    second = MemberHistoryFactoryV1.from_entry(_entry(confirmation, 12), [discovered])

    assert first.action == "discovered"
    assert second.action == "joined"
    assert second.fact_id == first.fact_id
    assert second.event_id not in (first.event_id, confirmation.id)
    assert second.revision == 2
    assert second.aggregate_version == 2
    assert second.stream_position == 12
    assert second.observed_at == first.observed_at
    assert second.observation_id == first.observation_id
    assert second.supporting_observation_ids == (
        confirmation.observation.observation_id,
    )
    assert second.occurred_at == confirmation.occurred_at
    assert second.correction_reason == confirmation.event_name


def test_confirmation_uses_only_preceding_evidence(member_key: MemberKey) -> None:
    origin = make_discovery(member_key)
    second = make_confirmation(origin)
    third = make_confirmation(origin, 3)
    history = [origin, second, third]

    through_second = MemberHistoryFactoryV1.from_entry(_entry(second, 2), history)
    through_third = MemberHistoryFactoryV1.from_entry(_entry(third, 3), history)

    assert through_second.supporting_observation_ids == (
        second.observation.observation_id,
    )
    assert through_third.supporting_observation_ids == (
        second.observation.observation_id,
        third.observation.observation_id,
    )

    with pytest.raises(CorruptedStreamException):
        MemberHistoryFactoryV1.from_entry(_entry(third, 3), [origin])


def test_sequence_key_must_match_member(member_key: MemberKey) -> None:
    entry = _entry(make_discovery(member_key), 1)

    with pytest.raises(CorruptedStreamException):
        MemberHistoryFactoryV1.from_entry(replace(entry, sequence_key="22"))
