from dataclasses import replace
from datetime import timedelta

import pytest

from src.domain.aggregates.exception import DifferentAggregatesEventsInStreamException
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.aggregates.role.exception import (
    InvalidRoleEventException,
    RoleObservationConflictException,
    RoleStreamMismatchException,
)
from src.domain.event.role import (
    GuildRoleChangedDomainEvent,
    GuildRoleCreatedDomainEvent,
    GuildRoleDeletedDomainEvent,
    GuildRoleDiscoveredDomainEvent,
)
from src.domain.factories.role import GuildRoleEventFactory
from src.domain.policies.role import RoleObservationPolicy
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.guild_role.base import RoleDetails, RoleKey
from src.domain.values.role import RoleDiscordIdValue
from tests.factories.history import role_observation


def test_role_history_preserves_known_fields_and_explicit_zero(
    role: GuildRoleAggregate,
    role_key: RoleKey,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    initial = RoleDetails(name="Mods", position=2, color=0xFF00, permissions=2**65)
    first = role_observation(role_key, 1)
    discovered = GuildRoleEventFactory.from_observation(role, first, initial)

    role.observe(discovered)
    role.observe(discovered)

    assert isinstance(discovered, GuildRoleDiscoveredDomainEvent)
    assert role.discovered_at == first.observed_at
    assert role.created_at is None
    assert role.creation_observed_at is None
    assert "Mods" not in repr(role)

    partial = RoleDetails(name="Staff", position=0)
    changed = GuildRoleEventFactory.from_observation(
        role, role_observation(role_key, 4), partial
    )
    role.observe(changed)
    role.observe(
        GuildRoleEventFactory.from_observation(
            role, role_observation(role_key, 5), partial
        )
    )

    assert isinstance(changed, GuildRoleChangedDomainEvent)
    assert role.details == replace(initial, name="Staff", position=0)
    assert role.current_version == AggregateVersion(2)

    cleared = replace(partial, color=0, permissions=0)
    role.observe(
        GuildRoleEventFactory.from_observation(
            role, role_observation(role_key, 6), cleared
        )
    )

    assert role.details == cleared

    deletion = role_observation(role_key, 7)
    deleted = GuildRoleDeletedDomainEvent(aggregate_id=role.id, observation=deletion)
    role.observe(deleted)
    role.observe(deleted)

    history = role.pull_events()

    assert len(history) == 4
    assert role.deleted_at == deletion.observed_at
    assert deletion.occurred_at is None
    assert role.details == cleared

    monkeypatch.delattr(RoleObservationPolicy, "accepts")

    assert GuildRoleAggregate.rehydrate(history[:1]).details == initial
    assert GuildRoleAggregate.rehydrate(history[:2]).details == replace(
        initial, name="Staff", position=0
    )

    restored = GuildRoleAggregate.rehydrate(history[::-1])

    assert restored.id == role.id
    assert restored.key == role_key
    assert restored.details == cleared
    assert restored.last_observation == deletion
    assert restored.deleted_at == role.deleted_at
    assert restored.loaded_version == role.current_version
    assert restored.pull_events() == []


@pytest.mark.parametrize("confirmed", [True, False])
def test_role_creation_and_deletion_keep_time_provenance(
    role: GuildRoleAggregate,
    role_key: RoleKey,
    confirmed: bool,
) -> None:
    first = role_observation(role_key, 1)
    last = role_observation(role_key, 4)

    if confirmed:
        first = replace(first, occurred_at=first.observed_at - timedelta(seconds=1))
        last = replace(last, occurred_at=last.observed_at - timedelta(seconds=1))

    event = GuildRoleEventFactory.from_observation(
        role, first, RoleDetails(name="Mods", position=0), created=True
    )
    role.observe(event)

    assert isinstance(event, GuildRoleCreatedDomainEvent)
    assert role.discovered_at is None
    assert role.creation_observed_at == first.observed_at
    assert role.created_at == first.occurred_at

    role.observe(GuildRoleDeletedDomainEvent(aggregate_id=role.id, observation=last))

    assert role.deleted_at == (last.occurred_at or last.observed_at)


def test_deletion_can_be_first_and_prevents_reopening(
    role: GuildRoleAggregate,
    role_key: RoleKey,
) -> None:
    event = GuildRoleDeletedDomainEvent(
        aggregate_id=role.id, observation=role_observation(role_key, 1)
    )
    role.observe(event)
    role.observe(replace(event, observation=role_observation(role_key, 2)))

    assert role.details is None
    assert role.discovered_at is None
    assert role.created_at is None

    with pytest.raises(InvalidRoleEventException):
        role.observe(
            GuildRoleEventFactory.from_observation(
                role,
                role_observation(role_key, 3),
                RoleDetails(name="Mods", position=1),
            )
        )

    assert role.pull_events() == [event]


def test_unchanged_role_still_checks_stream_and_position(
    role: GuildRoleAggregate,
    role_key: RoleKey,
) -> None:
    first = role_observation(role_key, 3)
    details = RoleDetails(name="Mods", position=1)
    role.observe(GuildRoleEventFactory.from_observation(role, first, details))
    role.pull_events()

    event = GuildRoleEventFactory.from_observation(
        role, role_observation(role_key, 4), details
    )

    with pytest.raises(DifferentAggregatesEventsInStreamException):
        role.observe(replace(event, aggregate_id=role.new_stream_id()))

    for key in (
        replace(role_key, guild_id=GuildDiscordIdValue("44")),
        replace(role_key, role_id=RoleDiscordIdValue("55")),
    ):
        with pytest.raises(RoleStreamMismatchException):
            role.observe(replace(event, observation=role_observation(key, 4)))

    for observation in (
        role_observation(role_key, 2),
        role_observation(role_key, 3),
        replace(first, stream_position=4),
    ):
        with pytest.raises(RoleObservationConflictException):
            role.observe(replace(event, observation=observation))

    with pytest.raises(RoleObservationConflictException):
        role.observe(
            replace(event, observation=first, details=replace(details, position=2))
        )

    assert role.last_observation == first
    assert role.details == details
    assert role.pull_events() == []


def test_role_history_rejects_impossible_transitions(
    role: GuildRoleAggregate,
    role_key: RoleKey,
) -> None:
    details = RoleDetails(name="Mods", position=1)
    first = GuildRoleEventFactory.from_observation(
        role, role_observation(role_key, 1), details
    )
    role.observe(first)

    second = role_observation(role_key, 2)
    duplicate = replace(
        first, observation=second, aggregate_version=AggregateVersion(2)
    )
    changed = GuildRoleChangedDomainEvent(
        aggregate_id=role.id, observation=second, details=details
    )
    deleted = GuildRoleDeletedDomainEvent(
        aggregate_id=role.id,
        observation=first.observation,
        aggregate_version=AggregateVersion(1),
    )

    with pytest.raises(InvalidRoleEventException):
        GuildRoleAggregate.rehydrate([changed])

    with pytest.raises(InvalidRoleEventException):
        GuildRoleAggregate.rehydrate([first, duplicate])

    with pytest.raises(InvalidRoleEventException):
        GuildRoleAggregate.rehydrate(
            [deleted, replace(changed, aggregate_version=AggregateVersion(2))]
        )

    with pytest.raises(RoleObservationConflictException):
        GuildRoleAggregate.rehydrate(
            [first, replace(duplicate, observation=first.observation)]
        )
