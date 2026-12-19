from dataclasses import replace
from datetime import timedelta

import pytest

from src.application.command.role.snapshots import RoleSnapshotFactory
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.aggregates.role.exception import InvalidRoleEventException
from src.domain.event.role import GuildRoleDeletedDomainEvent
from src.domain.factories.role import GuildRoleEventFactory
from src.domain.values.guild_role.base import RoleDetails, RoleKey
from tests.factories.history import role_observation


def test_snapshot_tracks_the_applied_role_version(
    role: GuildRoleAggregate,
    role_key: RoleKey,
) -> None:
    with pytest.raises(InvalidRoleEventException):
        RoleSnapshotFactory.from_role(role)

    first = role_observation(role_key, 1)
    details = RoleDetails(name="Mods", position=0, color=42, permissions=2**65)
    role.observe(GuildRoleEventFactory.from_observation(role, first, details))
    discovered = RoleSnapshotFactory.from_role(role)

    second = role_observation(role_key, 3)
    occurred_at = second.observed_at - timedelta(seconds=1)
    role.observe(
        GuildRoleEventFactory.from_observation(
            role,
            replace(second, occurred_at=occurred_at),
            RoleDetails(name="Staff", position=1),
        )
    )
    changed = RoleSnapshotFactory.from_role(role)

    role.observe(
        GuildRoleDeletedDomainEvent(
            aggregate_id=role.id, observation=role_observation(role_key, 4)
        )
    )

    with pytest.raises(InvalidRoleEventException):
        RoleSnapshotFactory.from_role(role)

    assert discovered.aggregate_id == changed.aggregate_id == role.id.value
    assert discovered.guild_id == role_key.guild_id.value
    assert discovered.role_id == role_key.role_id.value
    assert discovered.aggregate_version == 1
    assert discovered.valid_from == first.observed_at
    assert discovered.details == details
    assert changed.aggregate_version == 2
    assert changed.valid_from == occurred_at
    assert changed.details == replace(details, name="Staff", position=1)
    assert "Mods" not in repr(discovered)
