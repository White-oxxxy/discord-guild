from abc import ABC, abstractmethod
from dataclasses import dataclass

from src.application.event.member import DiscordProfileSnapshot, GuildMemberSnapshot
from src.application.event.role import GuildRoleSnapshot
from src.domain.event.member import GuildMemberLeftDomainEvent
from src.domain.event.role import GuildRoleDeletedDomainEvent

type PublishedEvent = (
    DiscordProfileSnapshot
    | GuildMemberSnapshot
    | GuildMemberLeftDomainEvent
    | GuildRoleSnapshot
    | GuildRoleDeletedDomainEvent
)


@dataclass
class EventBus(ABC):
    @abstractmethod
    async def publish(self, event: PublishedEvent) -> None: ...
