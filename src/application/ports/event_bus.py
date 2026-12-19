from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.event.member import DiscordProfileSnapshot, GuildMemberSnapshot
from src.domain.event.member import GuildMemberLeftDomainEvent

type PublishedEvent = (
    DiscordProfileSnapshot | GuildMemberSnapshot | GuildMemberLeftDomainEvent
)


@dataclass
class EventBus(ABC):
    @abstractmethod
    async def publish(self, event: PublishedEvent) -> None: ...
