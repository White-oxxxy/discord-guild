from dataclasses import dataclass
from datetime import datetime

from src.domain.entities.base import Entity
from src.domain.event.member import GuildMemberFactDomainEvent
from src.domain.values.entity import EntityIdValue


@dataclass(
    slots=True,
    kw_only=True,
    eq=False,
)
class MemberFact(Entity[EntityIdValue]):
    origin: GuildMemberFactDomainEvent
    revision: int
    occurred_at: datetime | None
    joined_at: datetime | None = None
    left_at: datetime | None = None
    first_other_at: datetime | None = None
    last_other_at: datetime | None = None

    @property
    def effective_at(self) -> datetime:
        return self.occurred_at or self.origin.observation.observed_at
