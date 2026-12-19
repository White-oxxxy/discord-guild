from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

from src.application.command.observation import ObservationCommand
from src.domain.values.profile.base import DiscordProfile, MemberProfile


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObserveGuildMemberCommand(ObservationCommand):
    user_id: str
    action: Literal["add", "update", "remove", "snapshot"]
    joined_at: datetime | None = None
    role_ids: tuple[str, ...] | None = None
    discord_profile: DiscordProfile | None = field(default=None, repr=False)
    member_profile: MemberProfile | None = field(default=None, repr=False)
    discord_profile_occurred_at: datetime | None = None
    member_profile_occurred_at: datetime | None = None
