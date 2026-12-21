from dataclasses import replace
from uuid import uuid4

import pytest

from src.domain.event.base import DomainEvent
from src.domain.event.member import (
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
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.factories.member_revision import MemberRevisionFactory
from src.domain.policies.member_audit import MemberAuditPolicy
from src.domain.values.entity import EntityIdValue
from src.domain.values.member.base import MemberKey, Source
from src.domain.values.role import RoleDiscordIdValue
from tests.factories.events import make_event
from tests.factories.history import observation


@pytest.mark.parametrize(
    "change_type",
    [
        MemberRoleDiscoveredDomainEvent,
        MemberRoleRemovedDomainEvent,
        MemberRoleDeletedDomainEvent,
        MemberRoleEndedWithMembershipDomainEvent,
    ],
)
def test_only_explicit_changes_in_the_same_direction_match(
    member_key: MemberKey,
    change_type: type[MemberRoleDomainEvent],
) -> None:
    audit = make_event(GuildMemberAuditObservedDomainEvent)
    assert isinstance(audit, GuildMemberAuditObservedDomainEvent)
    opening = GuildMemberJoinedDomainEvent(
        aggregate_id=EntityIdValue(uuid4()),
        observation=observation(member_key, 1),
    )
    change = change_type(
        aggregate_id=opening.aggregate_id,
        observation=observation(member_key, 2),
        membership_id=opening.id,
        role_id=RoleDiscordIdValue("33"),
    )
    policy = MemberAuditPolicy(member_key, [opening, change])

    assert policy.match([audit]) == {}

    if change_type is not MemberRoleRemovedDomainEvent:
        removal = replace(
            audit,
            entry=replace(audit.entry, added_role_ids=(), removed_role_ids=("33",)),
        )

        assert policy.match([removal]) == {}


def test_competing_audit_entries_clear_the_link(member_key: MemberKey) -> None:
    audit = make_event(GuildMemberAuditObservedDomainEvent)
    assert isinstance(audit, GuildMemberAuditObservedDomainEvent)
    other = replace(audit, entry=replace(audit.entry, audit_entry_id="56"))
    opening = GuildMemberJoinedDomainEvent(
        aggregate_id=EntityIdValue(uuid4()),
        observation=observation(member_key, 1),
    )
    change = MemberRoleAssignedDomainEvent(
        aggregate_id=opening.aggregate_id,
        observation=observation(member_key, 2),
        membership_id=opening.id,
        role_id=RoleDiscordIdValue("33"),
    )
    policy = MemberAuditPolicy(member_key, [opening, change])

    assert policy.match([audit]) == {audit.id: (change,)}
    assert policy.match([audit, other]) == {}


def test_kick_requires_a_known_period_and_a_recorded_departure(
    member_key: MemberKey,
) -> None:
    audit = make_event(GuildMemberAuditObservedDomainEvent)
    assert isinstance(audit, GuildMemberAuditObservedDomainEvent)
    kick = replace(audit, entry=replace(audit.entry, action="kick", added_role_ids=()))
    opening = GuildMemberJoinedDomainEvent(
        aggregate_id=EntityIdValue(uuid4()),
        observation=observation(member_key, 2),
    )
    departure = GuildMemberLeftDomainEvent(
        aggregate_id=opening.aggregate_id,
        observation=observation(member_key, 3),
        membership_id=opening.id,
    )
    confirmed = MemberFactTimeConfirmedDomainEvent(
        aggregate_id=opening.aggregate_id,
        observation=observation(member_key, 4),
        membership_id=opening.id,
        fact_id=opening.id,
        revision=2,
        occurred_at=observation(member_key, 1).observed_at,
    )

    assert MemberAuditPolicy(member_key, [opening, departure]).match([kick]) == {}
    assert MemberAuditPolicy(member_key, [opening, confirmed]).match([kick]) == {}

    policy = MemberAuditPolicy(member_key, [opening, departure, confirmed])

    assert policy.match([kick]) == {kick.id: (departure,)}

    history = [opening, departure, confirmed]
    revoked = MemberRevisionFactory.revoke_time(
        history,
        opening.id,
        replace(observation(member_key, 5), source=Source.RECONCILIATION),
        time_event_id=confirmed.id,
    )
    assert MemberAuditPolicy(member_key, [*history, *revoked]).match([kick]) == {}


def test_retracted_period_cannot_redirect_a_kick_to_an_older_period(
    member_key: MemberKey,
) -> None:
    audit = make_event(GuildMemberAuditObservedDomainEvent)
    assert isinstance(audit, GuildMemberAuditObservedDomainEvent)
    kick = replace(
        audit,
        entry=replace(
            audit.entry,
            action="kick",
            added_role_ids=(),
            audit_created_at=observation(member_key, 4).observed_at,
        ),
    )
    aggregate_id = EntityIdValue(uuid4())
    history: list[DomainEvent] = []

    for position in (1, 3):
        opening = GuildMemberJoinedDomainEvent(
            aggregate_id=aggregate_id, observation=observation(member_key, position)
        )
        departure = GuildMemberLeftDomainEvent(
            aggregate_id=aggregate_id,
            observation=observation(member_key, position + 1),
            membership_id=opening.id,
        )
        history.extend((opening, departure))

    assert MemberAuditPolicy(member_key, history).match([kick]) == {
        kick.id: (history[-1],)
    }

    history.extend(
        MemberRevisionFactory.retraction(
            history, history[2].id, observation(member_key, 5)
        )
    )

    assert MemberAuditPolicy(member_key, history).match([kick]) == {}
