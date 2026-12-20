from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest

from src.domain.aggregates.exception import (
    DifferentAggregatesEventsInStreamException,
    EventsVersionArentConsecutiveException,
    RehydrateFromEmptyStreamException,
)
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member.exception import (
    InvalidFactRevisionException,
    MemberObservationConflictException,
    MembershipConflictException,
    MemberStreamMismatchException,
)
from src.domain.event.member import (
    EmptyRolesDiscoveredDomainEvent,
    GuildMemberDiscoveredDomainEvent,
    GuildMemberFactDomainEvent,
    GuildMemberJoinedDomainEvent,
    GuildMemberLeftDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleDeletedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleDomainEvent,
    MemberRoleEndedWithMembershipDomainEvent,
    MemberRoleRemovedDomainEvent,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.validators.member import MemberHistoryValidator
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import Delivery, MemberKey, Source
from src.domain.values.role import RoleDiscordIdValue
from src.domain.values.user import UserDiscordIdValue
from tests.factories.history import fact, observation, roles


def test_discovery_is_not_a_live_join(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    origin = replace(
        observation(member_key, 1),
        source=Source.RECONCILIATION,
        delivery=Delivery.IMPORT,
    )

    for event in MemberEventFactory.from_observation(
        member,
        origin,
        joined=False,
        roles=roles("33"),
    ):
        member.observe(event)

    opening, baseline = member.pull_events()

    assert isinstance(opening, GuildMemberDiscoveredDomainEvent)
    assert isinstance(baseline, MemberRoleDiscoveredDomainEvent)
    assert opening.membership_id == opening.id == member.membership_id
    assert baseline.observation == opening.observation == origin
    assert opening.occurred_at is baseline.occurred_at is None

    joined_at = origin.observed_at - timedelta(days=12)

    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 4),
        joined=False,
        joined_at=joined_at,
        opening_fact=fact(opening),
    ):
        member.observe(event)

    (revised,) = member.pull_events()

    assert isinstance(revised, MemberFactTimeConfirmedDomainEvent)
    assert revised.fact_id == opening.id
    assert member.joined_at == joined_at
    assert opening.observation == origin
    assert member.roles == roles("33")

    with pytest.raises(InvalidFactRevisionException):
        MemberEventFactory.confirmation(
            member,
            fact(baseline),
            observation(member_key, 5),
            joined_at,
        )


def test_late_join_time_preserves_newer_role_and_position(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    first = observation(member_key, 1)
    late = observation(member_key, 2)
    latest = observation(member_key, 3)

    for evidence, assigned in ((first, roles()), (latest, roles("33"))):
        for event in MemberEventFactory.from_observation(
            member,
            evidence,
            joined=False,
            roles=assigned,
        ):
            member.observe(event)

    history = member.pull_events()
    opening = history[0]
    assert isinstance(opening, GuildMemberDiscoveredDomainEvent)

    joined_at = first.observed_at - timedelta(days=1)
    correction = MemberEventFactory.confirmation(member, fact(opening), late, joined_at)
    assert correction is not None

    member.observe(correction)
    assert member.pull_events() == [correction]
    assert correction.fact_id == opening.id
    assert correction.revision == 2
    assert correction.observation == late
    assert opening.occurred_at is None

    history.append(correction)
    MemberHistoryValidator.validate_references(history)
    restored = GuildMemberAggregate.rehydrate(history)

    for aggregate in (member, restored):
        assert aggregate.membership_id == opening.id
        assert aggregate.joined_at == joined_at
        assert aggregate.last_observation == latest
        assert aggregate.roles == roles("33")
        assert aggregate.pull_events() == []


def test_late_join_time_requires_matching_period_and_evidence(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    first = observation(member_key, 2)
    latest = observation(member_key, 4)
    opening = MemberEventFactory.opening(member.id, first, joined=False, joined_at=None)
    member.observe(opening)
    member.observe(
        EmptyRolesDiscoveredDomainEvent(
            aggregate_id=member.id,
            observation=latest,
            membership_id=opening.id,
        )
    )
    member.pull_events()

    evidence = observation(member_key, 3)
    correction = MemberEventFactory.confirmation(
        member, fact(opening), evidence, first.observed_at
    )
    assert correction is not None

    for invalid in (
        replace(correction, fact_id=uuid4()),
        replace(correction, membership_id=uuid4()),
        replace(correction, occurred_at=evidence.observed_at),
        replace(correction, revision=3),
    ):
        with pytest.raises(InvalidFactRevisionException):
            member.observe(invalid)

    for invalid_observation in (
        observation(member_key, 1),
        observation(member_key, 2),
        observation(member_key, 4),
        replace(evidence, observation_id=latest.observation_id),
    ):
        with pytest.raises(MemberObservationConflictException):
            member.observe(replace(correction, observation=invalid_observation))

    assert member.last_observation == latest
    assert member.joined_at is None
    assert member.pull_events() == []


def test_unknown_then_empty_then_repeated_role_changes(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    member.observe(
        GuildMemberJoinedDomainEvent(
            aggregate_id=member.id,
            observation=observation(member_key, 1),
        )
    )

    period = member.membership_id
    assert period is not None
    assert member.roles is None

    member.observe(
        EmptyRolesDiscoveredDomainEvent(
            aggregate_id=member.id,
            observation=observation(member_key, 2),
            membership_id=period,
        )
    )

    assert member.roles == roles()

    opening, baseline = member.pull_events()
    assert isinstance(baseline, EmptyRolesDiscoveredDomainEvent)

    for position, observed in [
        (3, roles("33")),
        (4, roles("44")),
        (5, roles("33", "44")),
    ]:
        for event in MemberEventFactory.role_changes(
            member,
            observation(member_key, position),
            period,
            observed,
        ):
            member.observe(event)
            member.observe(event)

    member.observe(
        GuildMemberJoinedDomainEvent(
            aggregate_id=member.id,
            observation=observation(member_key, 6),
        )
    )

    assert member.roles == roles("33", "44")

    events = member.pull_events()
    facts = [e for e in events if isinstance(e, MemberRoleDomainEvent)]

    assert [type(e) for e in facts] == [
        MemberRoleAssignedDomainEvent,
        MemberRoleRemovedDomainEvent,
        MemberRoleAssignedDomainEvent,
        MemberRoleAssignedDomainEvent,
    ]
    assert facts[1].observation == facts[2].observation
    assert facts[0].role_id == facts[3].role_id
    assert facts[0].id != facts[3].id

    restored = GuildMemberAggregate.rehydrate([opening, baseline, *events])

    assert restored.roles == member.roles
    assert restored.loaded_version == restored.current_version == AggregateVersion(6)
    assert restored.pull_events() == []


def test_role_deletion_exit_and_late_exit(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    first = observation(member_key, 1)

    for event in MemberEventFactory.from_observation(
        member,
        first,
        joined=True,
        roles=roles("33", "44"),
    ):
        member.observe(event)

    period = member.membership_id
    assert period is not None
    assert MemberEventFactory.from_observation(member, first, joined=True) == []
    assert (
        MemberEventFactory.from_observation(
            member,
            observation(member_key, 2),
            joined=True,
            roles=roles("44", "33"),
        )
        == []
    )
    assert member.current_version == AggregateVersion(3)

    member.observe(
        MemberRoleDeletedDomainEvent(
            aggregate_id=member.id,
            observation=observation(member_key, 3),
            membership_id=period,
            role_id=RoleDiscordIdValue("33"),
        )
    )

    for event in MemberEventFactory.departure(
        member,
        observation(member_key, 4),
        period,
    ):
        member.observe(event)

    assert member.roles is None and member.membership_id is None

    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 5),
        joined=True,
        roles=roles("55"),
    ):
        member.observe(event)

    new_period = member.membership_id
    assert new_period is not None and new_period != period

    with pytest.raises(MembershipConflictException):
        member.observe(
            GuildMemberLeftDomainEvent(
                aggregate_id=member.id,
                observation=observation(member_key, 6),
                membership_id=period,
            )
        )

    with pytest.raises(MembershipConflictException):
        member.observe(
            MemberRoleRemovedDomainEvent(
                aggregate_id=member.id,
                observation=observation(member_key, 7),
                membership_id=period,
                role_id=RoleDiscordIdValue("55"),
            )
        )

    history = member.pull_events()

    assert [type(e) for e in history] == [
        GuildMemberJoinedDomainEvent,
        MemberRoleDiscoveredDomainEvent,
        MemberRoleDiscoveredDomainEvent,
        MemberRoleDeletedDomainEvent,
        MemberRoleEndedWithMembershipDomainEvent,
        GuildMemberLeftDomainEvent,
        GuildMemberJoinedDomainEvent,
        MemberRoleDiscoveredDomainEvent,
    ]

    restored = GuildMemberAggregate.rehydrate(history)

    assert restored.membership_id == new_period
    assert restored.roles == roles("55")
    assert restored.pull_events() == []


def test_late_time_confirmation_keeps_new_membership(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    first = observation(member_key, 1)

    member.observe(
        GuildMemberJoinedDomainEvent(
            aggregate_id=member.id,
            observation=first,
            occurred_at=first.observed_at - timedelta(days=1),
        )
    )

    period = member.membership_id
    assert period is not None

    received = replace(observation(member_key, 2), delivery=Delivery.RESUME)
    member.observe(
        GuildMemberLeftDomainEvent(
            aggregate_id=member.id,
            observation=received,
            membership_id=period,
        )
    )

    member.observe(
        GuildMemberJoinedDomainEvent(
            aggregate_id=member.id,
            observation=observation(member_key, 3),
        )
    )

    current = member.membership_id
    history = member.pull_events()
    left = history[1]

    assert isinstance(left, GuildMemberLeftDomainEvent)
    assert left.effective_at == received.observed_at
    assert left.occurred_at is None

    exact = received.observed_at - timedelta(minutes=5)
    confirmation = observation(member_key, 4)
    correction = MemberEventFactory.confirmation(
        member,
        fact(left),
        confirmation,
        exact,
    )

    assert correction is not None

    member.observe(correction)
    (revision,) = member.pull_events()

    assert isinstance(revision, MemberFactTimeConfirmedDomainEvent)
    assert revision.observation == confirmation
    assert left.observation == received
    assert revision.occurred_at.date() < left.effective_at.date()
    assert revision.revision == 2 and revision.id != left.id
    assert revision.fact_id == left.id

    MemberHistoryValidator.validate_references([*history, revision])
    restored = GuildMemberAggregate.rehydrate([*history, revision])

    assert restored.membership_id == current
    assert restored.joined_at is None
    assert restored.pull_events() == []

    with pytest.raises(InvalidFactRevisionException):
        MemberHistoryValidator.validate_references(
            [*history, replace(revision, membership_id=uuid4())]
        )


def test_conflicting_join_does_not_replace_current_roles(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    first = observation(member_key, 1)

    for event in MemberEventFactory.from_observation(
        member,
        first,
        joined=True,
        roles=roles("33"),
    ):
        member.observe(event)

    member.pull_events()
    next_observation = observation(member_key, 2)

    with pytest.raises(MembershipConflictException):
        MemberEventFactory.from_observation(
            member,
            next_observation,
            joined=False,
            joined_at=next_observation.observed_at,
            roles=roles(),
        )

    assert member.roles == roles("33")
    assert member.pull_events() == []


def test_stream_boundaries(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    first = observation(member_key, 1)

    with pytest.raises(RehydrateFromEmptyStreamException):
        GuildMemberAggregate.rehydrate([])

    for event in MemberEventFactory.from_observation(
        member,
        first,
        joined=True,
        roles=roles("33"),
    ):
        member.observe(event)

    opening, role = member.pull_events()

    with pytest.raises(MembershipConflictException):
        member.observe(
            GuildMemberLeftDomainEvent(
                aggregate_id=member.id,
                observation=observation(member_key, 2),
                membership_id=uuid4(),
            )
        )

    with pytest.raises(MemberObservationConflictException):
        member.observe(
            GuildMemberJoinedDomainEvent(
                aggregate_id=member.id,
                observation=observation(member_key, 1),
            )
        )

    assert isinstance(role, MemberRoleDiscoveredDomainEvent)

    for wrong in (
        replace(member_key, guild_id=GuildDiscordIdValue("88")),
        replace(member_key, user_id=UserDiscordIdValue("88")),
    ):
        with pytest.raises(MemberStreamMismatchException):
            member.observe(replace(role, observation=observation(wrong, 2)))

    for invalid, error in (
        (
            replace(role, aggregate_version=AggregateVersion(3)),
            EventsVersionArentConsecutiveException,
        ),
        (
            replace(role, aggregate_id=EntityIdValue(uuid4())),
            DifferentAggregatesEventsInStreamException,
        ),
        (replace(role, membership_id=uuid4()), MembershipConflictException),
        (
            replace(role, observation=observation(member_key, 1)),
            MemberObservationConflictException,
        ),
    ):
        with pytest.raises(error):
            GuildMemberAggregate.rehydrate([opening, invalid])

    with pytest.raises(MemberStreamMismatchException):
        GuildMemberAggregate.rehydrate(
            [
                opening,
                replace(
                    role,
                    observation=observation(
                        replace(member_key, user_id=UserDiscordIdValue("77")),
                        2,
                    ),
                ),
            ]
        )


def test_replay_does_not_reopen_closed_period(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    opening = observation(member_key, 1)
    member.observe(
        GuildMemberJoinedDomainEvent(aggregate_id=member.id, observation=opening)
    )

    period = member.membership_id
    assert period is not None

    member.observe(
        GuildMemberLeftDomainEvent(
            aggregate_id=member.id,
            observation=observation(member_key, 5),
            membership_id=period,
        )
    )

    history = member.pull_events()
    restored = GuildMemberAggregate.rehydrate(history)

    with pytest.raises(MemberObservationConflictException):
        restored.observe(
            GuildMemberJoinedDomainEvent(aggregate_id=member.id, observation=opening)
        )

    assert restored.membership_id is None

    with pytest.raises(MemberObservationConflictException):
        restored.observe(
            GuildMemberJoinedDomainEvent(
                aggregate_id=member.id,
                observation=observation(member_key, 3),
            )
        )

    assert restored.pull_events() == []


def test_one_confirmation_for_multiple_roles(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    first = observation(member_key, 1)

    for event in MemberEventFactory.from_observation(
        member,
        first,
        joined=True,
        joined_at=first.observed_at,
        roles=roles(),
    ):
        member.observe(event)

    period = member.membership_id
    assert period is not None

    update = observation(member_key, 4)

    for event in MemberEventFactory.role_changes(
        member,
        update,
        period,
        roles("33", "44"),
    ):
        member.observe(event)

    history = member.pull_events()
    evidence = observation(member_key, 8)

    for event in history[2:]:
        assert isinstance(event, GuildMemberFactDomainEvent)

        with pytest.raises(InvalidFactRevisionException):
            MemberEventFactory.confirmation(
                member,
                fact(event, joined_at=first.observed_at),
                evidence,
                first.observed_at - timedelta(seconds=1),
            )

        correction = MemberEventFactory.confirmation(
            member,
            fact(event, joined_at=first.observed_at),
            evidence,
            update.observed_at,
        )

        assert correction is not None

        member.observe(correction)
        member.observe(correction)

    corrections = member.pull_events()
    assert len(corrections) == 2

    restored = GuildMemberAggregate.rehydrate([*history, *corrections])
    assert restored.roles == roles("33", "44")

    for event in corrections:
        assert isinstance(event, MemberFactTimeConfirmedDomainEvent)
        assert event.revision == 2


def test_many_periods_leave_only_current_state(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    for position in range(1, 2000, 2):
        opening = GuildMemberJoinedDomainEvent(
            aggregate_id=member.id,
            observation=observation(member_key, position),
        )

        member.observe(opening)
        member.observe(
            GuildMemberLeftDomainEvent(
                aggregate_id=member.id,
                observation=observation(member_key, position + 1),
                membership_id=opening.id,
            )
        )
        member.pull_events()

    assert member.current_version.value == 2000
    assert member.membership_id is None and member.roles is None
    assert member.opened_at is None and member.joined_at is None
    assert member.last_observation and member.last_observation.position == 2000
    assert member.pull_events() == []


def test_foreign_stream_is_rejected_before_observation_policy(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    opening = GuildMemberJoinedDomainEvent(
        aggregate_id=member.id,
        observation=observation(member_key, 1),
    )

    member.observe(opening)
    member.observe(opening)

    with pytest.raises(DifferentAggregatesEventsInStreamException):
        member.observe(
            replace(opening, aggregate_id=GuildMemberAggregate.new_stream_id())
        )

    assert member.pull_events() == [opening]
    assert member.current_version == AggregateVersion(1)


def test_confirmation_cannot_start_a_stream(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    event = MemberFactTimeConfirmedDomainEvent(
        aggregate_id=member.id,
        membership_id=uuid4(),
        observation=observation(member_key, 2),
        fact_id=uuid4(),
        revision=2,
        occurred_at=observation(member_key, 1).observed_at,
    )

    with pytest.raises(InvalidFactRevisionException):
        member.observe(event)

    with pytest.raises(InvalidFactRevisionException):
        GuildMemberAggregate.rehydrate([event])

    assert member.last_observation is None
    assert member.pull_events() == []


def test_closed_join_requires_evidence_inside_the_original_period(
    member_key: MemberKey,
    member: GuildMemberAggregate,
) -> None:
    first = observation(member_key, 2)
    opening = MemberEventFactory.opening(member.id, first, joined=False, joined_at=None)
    member.observe(opening)
    member.observe(
        GuildMemberLeftDomainEvent(
            aggregate_id=member.id,
            membership_id=opening.id,
            observation=observation(member_key, 4),
        )
    )
    returned = observation(member_key, 6)
    member.observe(
        GuildMemberJoinedDomainEvent(aggregate_id=member.id, observation=returned)
    )
    history = member.pull_events()

    correction = MemberEventFactory.confirmation(
        member,
        fact(opening),
        observation(member_key, 3),
        first.observed_at,
    )
    assert correction is not None

    for position in (1, 2, 4, 5):
        with pytest.raises(MemberObservationConflictException):
            member.observe(
                replace(correction, observation=observation(member_key, position))
            )

    unknown = uuid4()
    with pytest.raises(InvalidFactRevisionException):
        member.observe(replace(correction, fact_id=unknown, membership_id=unknown))

    with pytest.raises(InvalidFactRevisionException):
        member.observe(replace(correction, occurred_at=returned.observed_at))

    assert member.pull_events() == []
    member.observe(correction)
    assert member.pull_events() == [correction]

    restored = GuildMemberAggregate.rehydrate([*history, correction])
    assert restored.last_observation == returned
    assert restored.joined_at is None
    assert restored.pull_events() == []

    with pytest.raises(InvalidFactRevisionException):
        restored.observe(replace(correction, observation=observation(member_key, 3)))
