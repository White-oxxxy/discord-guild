from datetime import datetime
from uuid import UUID

from src.application.event.member import DiscordProfileSnapshot, GuildMemberSnapshot
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member.exception import MembershipConflictException
from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.aggregates.profile.exception import InvalidProfileEventException


class SnapshotFactory:
    @staticmethod
    def from_profile(profile: DiscordProfileAggregate) -> DiscordProfileSnapshot:
        valid_from = profile.valid_from

        if profile.user_id is None or profile.profile is None or valid_from is None:
            raise InvalidProfileEventException()

        return DiscordProfileSnapshot(
            aggregate_id=profile.id.value,
            aggregate_version=profile.current_version.value,
            user_id=profile.user_id.value,
            valid_from=valid_from,
            profile=profile.profile,
        )

    @staticmethod
    def from_member(
        member: GuildMemberAggregate,
        *,
        valid_from: datetime,
        sync_id: UUID | None,
    ) -> GuildMemberSnapshot:
        if member.key is None or member.membership_id is None:
            raise MembershipConflictException()

        return GuildMemberSnapshot(
            aggregate_id=member.id.value,
            aggregate_version=member.current_version.value,
            guild_id=member.key.guild_id.value,
            user_id=member.key.user_id.value,
            membership_id=member.membership_id,
            sync_id=sync_id,
            valid_from=valid_from,
            joined_at=member.joined_at,
            roles=member.roles,
            profile=member.profile,
        )
