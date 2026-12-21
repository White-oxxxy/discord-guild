from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest

from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.event.member import (
    GuildMemberLeftDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberRoleCorrectedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipCorrectedDomainEvent,
    MembershipRetractedDomainEvent,
)
from src.domain.factories.member import MemberEventFactory
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.validators.member import MemberHistoryValidator
from src.domain.validators.member_revision import MemberRevisionValidator
from src.domain.values.member.base import MemberKey, Source
from tests.factories.history import fact, observation, roles


def test_correct_initial_role_and_join_without_rewinding(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    first = observation(member_key, 10)

    for event in MemberEventFactory.from_observation(
        member, first, joined=False, roles=roles("33")
    ):
        member.observe(event)

    history = member.pull_events()
    opening, role = history
    assert isinstance(role, MemberRoleDiscoveredDomainEvent)

    joined_at = first.observed_at - timedelta(seconds=5)
    joined = MemberRevisionFactory.correction(
        history, opening.id, observation(member_key, 12), occurred_at=joined_at
    )
    assert isinstance(joined, MembershipCorrectedDomainEvent)
    member.observe(joined)
    history.extend(member.pull_events())

    evidence = observation(member_key, 8)
    assigned = MemberRevisionFactory.correction(
        history, role.id, evidence, occurred_at=evidence.observed_at
    )
    assert isinstance(assigned, MemberRoleCorrectedDomainEvent)
    assert assigned.revision == 2

    member.observe(assigned)
    member.observe(assigned)
    assert member.current_version.value == 4
    history.extend(member.pull_events())
    MemberHistoryValidator.validate_references(history)

    restored = GuildMemberAggregate.rehydrate(history)
    assert restored.joined_at == joined_at
    assert restored.roles == roles("33")
    assert restored.last_observation == first
    assert restored.pull_events() == []
    assert role.occurred_at is None

    assert (
        MemberRevisionFactory.correction(
            history, role.id, evidence, occurred_at=evidence.observed_at
        )
        is None
    )

    for second in (4, 11):
        with pytest.raises(InvalidFactRevisionException):
            MemberRevisionFactory.correction(
                history,
                role.id,
                observation(member_key, 15),
                occurred_at=observation(member_key, second).observed_at,
            )

    with pytest.raises(InvalidFactRevisionException):
        MemberRevisionFactory.correction(
            history, role.id, evidence, occurred_at=joined_at
        )

    next_revision = MemberRevisionFactory.correction(
        history, role.id, observation(member_key, 15), occurred_at=joined_at
    )
    assert next_revision is not None
    assert next_revision.revision == 3


@pytest.mark.parametrize("whole_period", [True, False])
def test_retract_only_complete_intervals(
    member: GuildMemberAggregate,
    member_key: MemberKey,
    whole_period: bool,
) -> None:
    for event in MemberEventFactory.from_observation(
        member,
        observation(member_key, 1),
        joined=False,
        roles=roles("33"),
    ):
        member.observe(event)

    history = member.pull_events()
    opening, role = history
    target = opening.id if whole_period else role.id
    evidence = observation(member_key, 8)

    with pytest.raises(InvalidFactRevisionException):
        MemberRevisionFactory.retraction(history, target, evidence)

    for event in MemberEventFactory.departure(
        member, observation(member_key, 3), opening.id
    ):
        member.observe(event)

    returned = observation(member_key, 5)
    for event in MemberEventFactory.from_observation(
        member,
        returned,
        joined=True,
        roles=roles("44"),
    ):
        member.observe(event)

    history.extend(member.pull_events())
    assert isinstance(history[3], GuildMemberLeftDomainEvent)

    events = MemberRevisionFactory.retraction(history, target, evidence)
    expected = history[:4] if whole_period else history[1:3]
    assert [event.fact_id for event in events] == [event.id for event in expected]
    assert all(event.revision == 2 for event in events)

    if whole_period:
        assert isinstance(events[0], MembershipRetractedDomainEvent)
        assert isinstance(events[-1], MembershipRetractedDomainEvent)
    else:
        assert all(
            isinstance(event, MemberRoleRetractedDomainEvent) for event in events
        )

    for revision in events:
        member.observe(revision)

    history.extend(member.pull_events())
    MemberHistoryValidator.validate_references(history)
    restored = GuildMemberAggregate.rehydrate(history)

    assert restored.membership_id == history[4].id
    assert restored.roles == roles("44")
    assert restored.last_observation == returned
    assert (opening.id in restored.unconfirmed_periods) is not whole_period
    assert restored.pull_events() == []

    with pytest.raises(InvalidFactRevisionException):
        MemberHistoryValidator.validate_references(history[:-1])

    with pytest.raises(InvalidFactRevisionException):
        MemberRevisionFactory.retraction(history, target, observation(member_key, 9))

    for invalid in (
        replace(events[-1], revision=3),
        replace(events[-1], membership_id=uuid4()),
        replace(events[-1], observation=observation(member_key, 9)),
    ):
        with pytest.raises(InvalidFactRevisionException):
            MemberHistoryValidator.validate_references([*history[:-1], invalid])


def test_retraction_follows_correction_and_preserves_a_later_assignment(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    for position, observed in (
        (1, roles()),
        (3, roles("33")),
        (4, roles()),
        (5, roles("33")),
    ):
        for event in MemberEventFactory.from_observation(
            member,
            observation(member_key, position),
            joined=position == 1,
            roles=observed,
        ):
            member.observe(event)

    history = member.pull_events()
    assigned = history[2]
    correction = MemberRevisionFactory.correction(
        history,
        assigned.id,
        observation(member_key, 6),
        occurred_at=observation(member_key, 2).observed_at,
    )
    assert correction is not None
    member.observe(correction)
    history.extend(member.pull_events())

    revisions = MemberRevisionFactory.retraction(
        history, assigned.id, observation(member_key, 7)
    )
    assert [(event.fact_id, event.revision) for event in revisions] == [
        (assigned.id, 3),
        (history[3].id, 2),
    ]

    for revision in revisions:
        member.observe(revision)

    history.extend(member.pull_events())
    MemberHistoryValidator.validate_references(history)
    assert GuildMemberAggregate.rehydrate(history).roles == roles("33")

    with pytest.raises(InvalidFactRevisionException):
        MemberRevisionFactory.correction(
            history,
            assigned.id,
            observation(member_key, 8),
            occurred_at=observation(member_key, 3).observed_at,
        )


@pytest.mark.parametrize("second", [4, 5, 6, 8, 9])
def test_revision_respects_recovered_departure_bounds(
    member: GuildMemberAggregate,
    member_key: MemberKey,
    second: int,
) -> None:
    first = observation(member_key, 1)
    member.observe(
        MemberEventFactory.opening(member.id, first, joined=True, joined_at=None)
    )
    opening = member.pull_events()[0]
    departure = replace(
        observation(member_key, 10),
        source=Source.AUDIT,
        last_confirmed_at=observation(member_key, 5).observed_at,
        first_conflicting_at=observation(member_key, 8).observed_at,
    )

    for event in MemberEventFactory.departure(member, departure, opening.id):
        member.observe(event)

    history = [opening, *member.pull_events()]
    left = history[-1]
    assert isinstance(left, GuildMemberLeftDomainEvent)

    evidence = observation(member_key, 12)
    occurred_at = observation(member_key, second).observed_at

    if 5 < second <= 8:
        correction = MemberRevisionFactory.correction(
            history, left.id, evidence, occurred_at=occurred_at
        )
        assert correction is not None
        member.observe(correction)
        MemberHistoryValidator.validate_references([*history, *member.pull_events()])
        return

    with pytest.raises(InvalidFactRevisionException):
        MemberRevisionFactory.correction(
            history, left.id, evidence, occurred_at=occurred_at
        )

    with pytest.raises(InvalidFactRevisionException):
        MemberEventFactory.confirmation(member, fact(left), evidence, occurred_at)

    for revision_type in (
        MembershipCorrectedDomainEvent,
        MemberFactTimeConfirmedDomainEvent,
    ):
        revision = revision_type(
            aggregate_id=member.id,
            membership_id=opening.id,
            fact_id=left.id,
            observation=evidence,
            occurred_at=occurred_at,
            revision=2,
        )
        revision.aggregate_version = left.aggregate_version.bump()

        with pytest.raises(InvalidFactRevisionException):
            MemberHistoryValidator.validate_references([*history, revision])


def test_correct_departure_and_role_endings_together(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    for event in MemberEventFactory.from_observation(
        member, observation(member_key, 1), joined=True, roles=roles("33", "44", "55")
    ):
        member.observe(event)

    period = member.membership_id
    assert period is not None

    for event in MemberEventFactory.role_changes(
        member, observation(member_key, 4), period, roles("33", "44")
    ):
        member.observe(event)

    for event in MemberEventFactory.departure(
        member, observation(member_key, 10), period
    ):
        member.observe(event)

    history = member.pull_events()
    first, second, left = history[-3:]
    returned = observation(member_key, 12)

    for event in MemberEventFactory.from_observation(
        member, returned, joined=True, roles=roles("33")
    ):
        member.observe(event)

    history.extend(member.pull_events())
    evidence = observation(member_key, 15)
    exact = observation(member_key, 7).observed_at

    for target in (first, second, left):
        with pytest.raises(InvalidFactRevisionException):
            MemberRevisionFactory.correction(
                history, target.id, evidence, occurred_at=exact
            )

    with pytest.raises(InvalidFactRevisionException):
        MemberRevisionFactory.corrections(
            history,
            left.id,
            evidence,
            occurred_at=observation(member_key, 3).observed_at,
        )

    changes = MemberRevisionFactory.corrections(
        history, left.id, evidence, occurred_at=exact
    )
    assert [event.fact_id for event in changes] == [left.id, first.id, second.id]
    assert isinstance(changes[0], MembershipCorrectedDomainEvent)
    assert all(
        isinstance(event, MemberRoleCorrectedDomainEvent) for event in changes[1:]
    )

    for change in changes:
        assert change.observation == evidence
        assert change.occurred_at == exact
        assert change.revision == 2
        member.observe(change)

    revised = [*history, *member.pull_events()]
    MemberHistoryValidator.validate_references(revised)
    restored = GuildMemberAggregate.rehydrate(revised)
    assert restored.last_observation == returned
    assert restored.roles == roles("33")
    assert restored.pull_events() == []
    assert (
        MemberRevisionFactory.corrections(revised, left.id, evidence, occurred_at=exact)
        == []
    )

    for second_of_exit in (6, 8):
        updates = MemberRevisionFactory.corrections(
            revised,
            left.id,
            observation(member_key, 16),
            occurred_at=observation(member_key, second_of_exit).observed_at,
        )
        assert [event.revision for event in updates] == [3, 3, 3]

    for invalid in (
        changes[:-1],
        changes[1:],
        [changes[0], replace(changes[1], fact_id=second.id), changes[2]],
        [*changes[:-1], replace(changes[-1], occurred_at=exact + timedelta(seconds=1))],
        [*changes[:-1], replace(changes[-1], observation=observation(member_key, 16))],
    ):
        with pytest.raises(InvalidFactRevisionException):
            MemberHistoryValidator.validate_references([*history, *invalid])


def test_departure_excludes_retracted_roles_and_rejects_partial_confirmation(
    member: GuildMemberAggregate,
    member_key: MemberKey,
) -> None:
    for event in MemberEventFactory.from_observation(
        member, observation(member_key, 1), joined=True, roles=roles("33", "44")
    ):
        member.observe(event)

    period = member.membership_id
    assert period is not None

    for event in MemberEventFactory.departure(
        member, observation(member_key, 10), period
    ):
        member.observe(event)

    history = member.pull_events()
    _, assigned, _, ended, remaining, left = history
    evidence = observation(member_key, 15)
    exact = observation(member_key, 7).observed_at

    for target in (left, ended):
        confirmation = MemberFactTimeConfirmedDomainEvent(
            aggregate_id=member.id,
            membership_id=period,
            fact_id=target.id,
            observation=evidence,
            occurred_at=exact,
            revision=2,
            aggregate_version=left.aggregate_version.bump(),
        )

        with pytest.raises(InvalidFactRevisionException):
            MemberHistoryValidator.validate_references([*history, confirmation])

    for revision in MemberRevisionFactory.retraction(
        history, assigned.id, observation(member_key, 12)
    ):
        member.observe(revision)

    history.extend(member.pull_events())
    changes = MemberRevisionFactory.corrections(
        history, left.id, evidence, occurred_at=exact
    )
    assert [change.fact_id for change in changes] == [left.id, remaining.id]

    for change in changes:
        member.observe(change)

    MemberHistoryValidator.validate_references([*history, *member.pull_events()])


@pytest.mark.parametrize("target_index", [-1, -2], ids=["exit", "role-ending"])
def test_stored_time_confirmation_can_precede_group_correction(
    member: GuildMemberAggregate,
    member_key: MemberKey,
    target_index: int,
) -> None:
    for event in MemberEventFactory.from_observation(
        member, observation(member_key, 1), joined=True, roles=roles("33")
    ):
        member.observe(event)

    period = member.membership_id
    assert period is not None

    for event in MemberEventFactory.departure(
        member, observation(member_key, 10), period
    ):
        member.observe(event)

    history = member.pull_events()
    ending, left = history[-2:]
    target = history[target_index]
    confirmation = MemberFactTimeConfirmedDomainEvent(
        aggregate_id=member.id,
        membership_id=period,
        fact_id=target.id,
        observation=observation(member_key, 12),
        occurred_at=observation(member_key, 7).observed_at,
        revision=2,
    )
    member.observe(confirmation)
    stored = [*history, *member.pull_events()]

    with pytest.raises(InvalidFactRevisionException):
        MemberHistoryValidator.validate_references(stored, stored_version=len(history))

    MemberHistoryValidator.validate_references(stored, stored_version=len(stored))
    restored = GuildMemberAggregate.rehydrate(stored)
    assert restored.pull_events() == []

    for invalid in (
        replace(confirmation, revision=3),
        replace(confirmation, fact_id=uuid4()),
        replace(confirmation, membership_id=uuid4()),
    ):
        with pytest.raises(InvalidFactRevisionException):
            MemberHistoryValidator.validate_references(
                [*history, invalid], stored_version=len(stored)
            )

    changes = MemberRevisionFactory.corrections(
        stored,
        left.id,
        observation(member_key, 15),
        occurred_at=observation(member_key, 8).observed_at,
    )
    assert [event.fact_id for event in changes] == [left.id, ending.id]
    assert [event.revision for event in changes] == (
        [3, 2] if target is left else [2, 3]
    )

    for change in changes:
        restored.observe(change)

    revised = [*stored, *restored.pull_events()]
    MemberHistoryValidator.validate_references(revised, stored_version=len(stored))

    with pytest.raises(InvalidFactRevisionException):
        MemberHistoryValidator.validate_references(
            revised[:-1], stored_version=len(revised) - 1
        )


def test_complete_role_endings_for_confirmed_departure(
    member: GuildMemberAggregate, member_key: MemberKey
) -> None:
    for event in MemberEventFactory.from_observation(
        member, observation(member_key, 1), joined=True, roles=roles("33", "44", "55")
    ):
        member.observe(event)

    period = member.membership_id
    assert period is not None

    for event in MemberEventFactory.departure(
        member, observation(member_key, 10), period
    ):
        member.observe(event)

    history = member.pull_events()
    known, first, second, left = history[-4:]
    exact = observation(member_key, 7).observed_at
    evidence = replace(observation(member_key, 16), source=Source.RECONCILIATION)
    complete = MemberRevisionFactory.complete_role_endings

    with pytest.raises(InvalidFactRevisionException):
        complete(history, left.id, evidence, occurred_at=exact)

    for position, target in enumerate((left, known), 11):
        member.observe(
            MemberFactTimeConfirmedDomainEvent(
                aggregate_id=member.id,
                membership_id=period,
                fact_id=target.id,
                observation=observation(member_key, position),
                occurred_at=exact,
                revision=2,
            )
        )

    exit_time, role_time = member.pull_events()
    history.extend([exit_time, role_time])
    returned = observation(member_key, 14)

    for event in MemberEventFactory.from_observation(
        member, returned, joined=True, roles=roles("44")
    ):
        member.observe(event)

    history.extend(member.pull_events())
    changes = complete(history, left.id, evidence, occurred_at=exact)
    assert [change.fact_id for change in changes] == [first.id, second.id]

    for change in changes:
        assert change.departure_fact_id == left.id
        assert change.occurred_at == exact
        assert change.observation == evidence
        assert change.revision == 2
        member.observe(change)

    revised = [*history, *member.pull_events()]
    MemberHistoryValidator.validate_references(revised, stored_version=len(history))
    assert complete(revised, left.id, evidence, occurred_at=exact) == []

    restored = GuildMemberAggregate.rehydrate(revised)
    assert restored.last_observation == returned
    assert restored.roles == roles("44")
    assert restored.pull_events() == []

    for invalid in (
        changes[:1],
        changes[1:],
        [changes[0], replace(changes[1], departure_fact_id=uuid4())],
        [
            changes[0],
            replace(changes[1], observation=replace(evidence, observation_id=uuid4())),
        ],
    ):
        with pytest.raises(InvalidFactRevisionException):
            MemberHistoryValidator.validate_references(
                [*history, *invalid], stored_version=len(history)
            )

    for target_id, decision, timestamp in (
        (known.id, evidence, exact),
        (left.id, returned, exact),
        (left.id, replace(evidence, observation_id=returned.observation_id), exact),
        (left.id, evidence, exact + timedelta(seconds=1)),
    ):
        with pytest.raises(InvalidFactRevisionException):
            complete(history, target_id, decision, occurred_at=timestamp)

    revoked = MemberRevisionFactory.revoke_time(
        revised,
        left.id,
        replace(evidence, observation_id=uuid4()),
        time_event_id=exit_time.id,
    )
    assert [event.fact_id for event in revoked] == [left.id, first.id, second.id]

    for change in revoked:
        member.observe(change)

    revised.extend(member.pull_events())
    revisions = MemberRevisionValidator(revised, stored_version=len(history))
    assert revisions.times == {known.id: exact}
    assert revisions.time_sources[known.id] == role_time

    restored = GuildMemberAggregate.rehydrate(revised)
    assert restored.last_observation == returned
    assert restored.roles == roles("44")


def test_conflicting_role_time_blocks_completion_until_assignment_retracted(
    member: GuildMemberAggregate, member_key: MemberKey
) -> None:
    for event in MemberEventFactory.from_observation(
        member, observation(member_key, 1), joined=True, roles=roles("33", "44")
    ):
        member.observe(event)

    period = member.membership_id
    assert period is not None

    for event in MemberEventFactory.departure(
        member, observation(member_key, 10), period
    ):
        member.observe(event)

    history = member.pull_events()
    _, assignment, _, ending, remaining, left = history
    exact = observation(member_key, 7).observed_at
    decision = replace(observation(member_key, 15), source=Source.RECONCILIATION)

    for position, target, timestamp in (
        (11, left, exact),
        (12, ending, exact - timedelta(seconds=1)),
    ):
        member.observe(
            MemberFactTimeConfirmedDomainEvent(
                aggregate_id=member.id,
                membership_id=period,
                fact_id=target.id,
                observation=observation(member_key, position),
                occurred_at=timestamp,
                revision=2,
            )
        )

    history.extend(member.pull_events())

    with pytest.raises(InvalidFactRevisionException):
        MemberRevisionFactory.complete_role_endings(
            history, left.id, decision, occurred_at=exact
        )

    for change in MemberRevisionFactory.retraction(
        history, assignment.id, observation(member_key, 14)
    ):
        member.observe(change)

    history.extend(member.pull_events())
    (confirmation,) = MemberRevisionFactory.complete_role_endings(
        history, left.id, decision, occurred_at=exact
    )
    assert confirmation.fact_id == remaining.id
    member.observe(confirmation)
    MemberHistoryValidator.validate_references(
        [*history, *member.pull_events()], stored_version=len(history)
    )


def test_revoke_join_time_preserves_membership_and_allows_new_confirmation(
    member: GuildMemberAggregate, member_key: MemberKey
) -> None:
    first = observation(member_key, 10)
    exact = observation(member_key, 3).observed_at
    opening = MemberEventFactory.opening(member.id, first, joined=True, joined_at=exact)
    member.observe(opening)
    history = member.pull_events()
    decision = replace(observation(member_key, 11), source=Source.RECONCILIATION)
    revoke = MemberRevisionFactory.revoke_time

    for invalid in (first, replace(decision, observation_id=first.observation_id)):
        with pytest.raises(InvalidFactRevisionException):
            revoke(history, opening.id, invalid, time_event_id=opening.id)

    (revoked,) = revoke(history, opening.id, decision, time_event_id=opening.id)
    assert revoked.revision == 2

    member.observe(revoked)
    history.extend(member.pull_events())
    revisions = MemberRevisionValidator(history)
    assert revisions.origin(opening.id) == opening
    assert opening.occurred_at == exact
    assert opening.id not in revisions.times

    restored = GuildMemberAggregate.rehydrate(history)
    assert restored.membership_id == opening.id
    assert restored.joined_at is None
    assert restored.opened_at == first.observed_at
    assert restored.last_observation == first
    assert restored.pull_events() == []

    with pytest.raises(InvalidFactRevisionException):
        revoke(history, opening.id, decision, time_event_id=opening.id)

    confirmed = MemberRevisionFactory.correction(
        history, opening.id, observation(member_key, 12), occurred_at=exact
    )
    assert confirmed is not None
    assert confirmed.revision == 3
    restored.observe(confirmed)
    history.extend(restored.pull_events())
    assert restored.joined_at == exact

    later = replace(observation(member_key, 13), source=Source.RECONCILIATION)
    with pytest.raises(InvalidFactRevisionException):
        revoke(history, opening.id, later, time_event_id=opening.id)

    with pytest.raises(InvalidFactRevisionException):
        MemberHistoryValidator.validate_references(
            [*history, replace(revoked, revision=4, observation=later)]
        )


def test_revoke_departure_time_requires_complete_dependent_group(
    member: GuildMemberAggregate, member_key: MemberKey
) -> None:
    for event in MemberEventFactory.from_observation(
        member, observation(member_key, 1), joined=True, roles=roles("33", "44")
    ):
        member.observe(event)

    period = member.membership_id
    assert period is not None

    for event in MemberEventFactory.departure(
        member, observation(member_key, 10), period
    ):
        member.observe(event)

    history = member.pull_events()
    first, second, left = history[-3:]
    corrections = MemberRevisionFactory.corrections(
        history,
        left.id,
        observation(member_key, 11),
        occurred_at=observation(member_key, 8).observed_at,
    )

    for change in corrections:
        member.observe(change)

    history.extend(member.pull_events())
    decision = replace(observation(member_key, 12), source=Source.RECONCILIATION)
    revoked = MemberRevisionFactory.revoke_time(
        history, left.id, decision, time_event_id=corrections[0].id
    )
    assert [event.fact_id for event in revoked] == [left.id, first.id, second.id]
    assert [event.time_event_id for event in revoked] == [
        event.id for event in corrections
    ]

    for invalid in (
        revoked[:2],
        revoked[1:],
        [revoked[0], revoked[2], revoked[1]],
        [revoked[0], replace(revoked[1], time_event_id=uuid4()), revoked[2]],
        [
            revoked[0],
            revoked[1],
            replace(revoked[2], observation=replace(decision, observation_id=uuid4())),
        ],
    ):
        with pytest.raises(InvalidFactRevisionException):
            MemberHistoryValidator.validate_references([*history, *invalid])

    for change in revoked:
        member.observe(change)

    history.extend(member.pull_events())
    revisions = MemberRevisionValidator(history)
    assert not revisions.times
    assert all(change.fact_id in revisions.active for change in revoked)
    assert GuildMemberAggregate.rehydrate(history).membership_id is None


def test_revoke_previous_join_preserves_current_join_and_uses_observed_boundary(
    member: GuildMemberAggregate, member_key: MemberKey
) -> None:
    opening = MemberEventFactory.opening(
        member.id,
        observation(member_key, 10),
        joined=True,
        joined_at=observation(member_key, 2).observed_at,
    )
    member.observe(opening)

    for event in MemberEventFactory.departure(
        member, observation(member_key, 12), opening.id
    ):
        member.observe(event)

    current = MemberEventFactory.opening(
        member.id,
        observation(member_key, 20),
        joined=True,
        joined_at=observation(member_key, 15).observed_at,
    )
    member.observe(current)
    history = member.pull_events()
    left = history[1]

    for change in MemberRevisionFactory.revoke_time(
        history,
        opening.id,
        replace(observation(member_key, 21), source=Source.RECONCILIATION),
        time_event_id=opening.id,
    ):
        member.observe(change)

    history.extend(member.pull_events())
    restored = GuildMemberAggregate.rehydrate(history)
    assert restored.membership_id == current.id
    assert restored.joined_at == current.occurred_at
    assert restored.last_observation == current.observation

    departure = MemberRevisionFactory.correction(
        history,
        left.id,
        observation(member_key, 22),
        occurred_at=observation(member_key, 11).observed_at,
    )
    assert departure is not None
    member.observe(departure)
    history.extend(member.pull_events())

    for change in MemberRevisionFactory.revoke_time(
        history,
        left.id,
        replace(observation(member_key, 23), source=Source.RECONCILIATION),
        time_event_id=departure.id,
    ):
        member.observe(change)

    history.extend(member.pull_events())

    with pytest.raises(InvalidFactRevisionException):
        MemberRevisionFactory.correction(
            history,
            current.id,
            observation(member_key, 24),
            occurred_at=observation(member_key, 12).observed_at
            - timedelta(milliseconds=1),
        )
