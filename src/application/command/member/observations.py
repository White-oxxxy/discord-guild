from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.revise_member_history.command import (
    ReviseMemberHistoryCommand,
)
from src.application.command.member_audit.observe_guild_member_audit.command import (
    ObserveGuildMemberAuditCommand,
)
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.guild_role.base import RoleObservation
from src.domain.values.member.base import Delivery, MemberKey, MemberObservation, Source
from src.domain.values.profile.base import ProfileObservation
from src.domain.values.user import UserDiscordIdValue


class MemberObservationFactory:
    def from_command(
        self,
        command: ObserveGuildMemberCommand
        | ObserveGuildMemberAuditCommand
        | ReviseMemberHistoryCommand,
    ) -> MemberObservation:
        return MemberObservation(
            key=MemberKey(
                guild_id=GuildDiscordIdValue(command.guild_id),
                user_id=UserDiscordIdValue(command.user_id),
            ),
            observation_id=command.observation_id,
            position=command.stream_position,
            observed_at=command.observed_at,
            source=Source(command.source),
            delivery=Delivery(command.delivery),
        )

    def from_role(
        self,
        key: MemberKey,
        observation: RoleObservation,
    ) -> MemberObservation:
        return MemberObservation(
            key=key,
            observation_id=observation.observation_id,
            position=observation.stream_position,
            source=observation.source,
            delivery=observation.delivery,
            observed_at=observation.observed_at,
        )

    def to_profile(self, observation: MemberObservation) -> ProfileObservation:
        return ProfileObservation(
            user_id=observation.key.user_id,
            observation_id=observation.observation_id,
            source=observation.source,
            delivery=observation.delivery,
            observed_at=observation.observed_at,
        )
