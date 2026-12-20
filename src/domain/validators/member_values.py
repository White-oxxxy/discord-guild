from typing import TYPE_CHECKING

from src.domain.validators.discord_id import is_snowflake
from src.domain.validators.values import require_position, require_utc, require_uuid
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.exception import (
    InvalidAuditEntryException,
    InvalidMemberKeyException,
    InvalidMemberRolesException,
    InvalidObservationBoundsException,
    InvalidObservationOriginException,
)
from src.domain.values.role import RoleDiscordIdValue
from src.domain.values.user import UserDiscordIdValue

if TYPE_CHECKING:
    from src.domain.values.member.base import (
        MemberAuditEntry,
        MemberKey,
        MemberObservation,
        MemberRoles,
    )


class MemberValueValidator:
    @staticmethod
    def validate_key(key: MemberKey) -> None:
        if not isinstance(key.guild_id, GuildDiscordIdValue) or not isinstance(
            key.user_id,
            UserDiscordIdValue,
        ):
            raise InvalidMemberKeyException()

        if not is_snowflake(key.guild_id.value) or not is_snowflake(key.user_id.value):
            raise InvalidMemberKeyException()

    @staticmethod
    def validate_roles(roles: MemberRoles) -> None:
        if not isinstance(roles.ids, frozenset) or not all(
            isinstance(role, RoleDiscordIdValue) and is_snowflake(role.value)
            for role in roles.ids
        ):
            raise InvalidMemberRolesException()

    @staticmethod
    def validate_observation(observation: MemberObservation) -> None:
        from src.domain.values.member.base import Delivery, MemberKey, Source

        if not isinstance(observation.key, MemberKey):
            raise InvalidMemberKeyException()

        require_uuid(observation.observation_id)
        require_position(observation.position)

        if not isinstance(observation.source, Source) or not isinstance(
            observation.delivery,
            Delivery,
        ):
            raise InvalidObservationOriginException()

        require_utc(observation.observed_at)

        start = observation.last_confirmed_at
        end = observation.first_conflicting_at

        if start is not None:
            require_utc(start)

        if end is not None:
            require_utc(end)

        if start is not None and end is not None and start > end:
            raise InvalidObservationBoundsException()

    @staticmethod
    def validate_audit_entry(entry: MemberAuditEntry) -> None:
        require_utc(entry.audit_created_at)

        if not isinstance(entry.audit_entry_id, str) or not is_snowflake(
            entry.audit_entry_id
        ):
            raise InvalidAuditEntryException()

        if not isinstance(entry.added_role_ids, tuple) or not isinstance(
            entry.removed_role_ids, tuple
        ):
            raise InvalidAuditEntryException()

        roles = entry.added_role_ids + entry.removed_role_ids

        if entry.action == "kick" and not roles:
            return

        if (
            entry.action != "role_update"
            or not roles
            or not all(isinstance(role, str) and is_snowflake(role) for role in roles)
            or len(roles) != len(set(roles))
        ):
            raise InvalidAuditEntryException()
