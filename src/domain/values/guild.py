from dataclasses import dataclass

from src.domain.values.discord_id import DiscordIdValue


@dataclass(
    frozen=True,
    slots=True,
)
class GuildDiscordIdValue(DiscordIdValue):
    pass
