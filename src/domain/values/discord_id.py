from dataclasses import dataclass

from src.domain.validators.discord_id import DiscordIdValidator
from src.domain.values.base import SimpleValueObject


@dataclass(
    frozen=True,
    slots=True,
)
class DiscordIdValue(SimpleValueObject[str]):
    def __post_init__(self) -> None:
        DiscordIdValidator.validate(self.value)
