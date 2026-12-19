from datetime import datetime

from adaptix import P
from adaptix.conversion import impl_converter, link

from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.domain.values.profile.base import UNSET, DiscordProfile, MemberProfile
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    ObservedDiscordProfile,
    ObservedMemberProfile,
    ObservedMemberRoles,
    ObservedProfileText,
)


def _text(value: ObservedProfileText | None) -> str | None | UNSET:
    return UNSET if value is None else value.value


def _discord(profile: ObservedDiscordProfile | None) -> DiscordProfile | None:
    if profile is None:
        return None

    return DiscordProfile(
        username=UNSET if profile.username is None else profile.username,
        global_name=_text(profile.global_name),
        avatar_hash=_text(profile.avatar_hash),
        banner_hash=_text(profile.banner_hash),
        is_bot=UNSET if profile.is_bot is None else profile.is_bot,
    )


def _member(profile: ObservedMemberProfile | None) -> MemberProfile | None:
    if profile is None:
        return None

    return MemberProfile(
        nickname=_text(profile.nickname),
        avatar_hash=_text(profile.avatar_hash),
        banner_hash=_text(profile.banner_hash),
    )


def _occurred_at(
    profile: ObservedMemberProfile | ObservedDiscordProfile | None,
) -> datetime | None:
    return profile.occurred_at if profile is not None else None


def _roles(roles: ObservedMemberRoles | None) -> tuple[str, ...] | None:
    return roles.role_ids if roles is not None else None


class MemberObservationConvertor:
    @staticmethod
    @impl_converter(
        recipe=[
            link(P.roles, P.role_ids, coercer=_roles),
            link(P.discord_profile, P.discord_profile, coercer=_discord),
            link(P.member_profile, P.member_profile, coercer=_member),
            link(
                P.discord_profile, P.discord_profile_occurred_at, coercer=_occurred_at
            ),
            link(P.member_profile, P.member_profile_occurred_at, coercer=_occurred_at),
        ]
    )
    def to_command(
        event: GuildMemberObservedIntegrationEvent,
    ) -> ObserveGuildMemberCommand: ...
