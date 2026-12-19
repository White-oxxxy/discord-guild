from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID

from src.domain.validators.directory_sync_values import validate_sync_observation
from src.domain.values.base import CompositeValueObject
from src.domain.values.guild import GuildDiscordIdValue
from src.domain.values.member.base import Delivery

DirectoryScope = Literal["members", "roles"]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DirectorySyncObservation(CompositeValueObject):
    guild_id: GuildDiscordIdValue
    sync_id: UUID
    scope: DirectoryScope
    observation_id: UUID
    stream_position: int
    observed_at: datetime
    delivery: Delivery

    def __post_init__(self) -> None:
        validate_sync_observation(self)
