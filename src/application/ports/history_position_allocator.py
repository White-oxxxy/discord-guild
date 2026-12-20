from abc import ABC, abstractmethod


class HistoryPositionAllocator(ABC):
    @abstractmethod
    async def allocate(self, guild_id: str, count: int) -> range: ...
