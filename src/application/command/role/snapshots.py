from src.application.event.role import GuildRoleSnapshot
from src.domain.aggregates.role.base import GuildRoleAggregate
from src.domain.aggregates.role.exception import InvalidRoleEventException


class RoleSnapshotFactory:
    @staticmethod
    def from_role(role: GuildRoleAggregate) -> GuildRoleSnapshot:
        observation = role.last_observation

        if observation is None or role.details is None or role.deleted_at is not None:
            raise InvalidRoleEventException()

        return GuildRoleSnapshot(
            aggregate_id=role.id.value,
            aggregate_version=role.current_version.value,
            guild_id=observation.key.guild_id.value,
            role_id=observation.key.role_id.value,
            valid_from=observation.occurred_at or observation.observed_at,
            details=role.details,
        )
