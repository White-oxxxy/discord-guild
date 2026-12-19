from abc import abstractmethod

from src.application.ports.readers.base import Reader


class DirectoryPositionReader(Reader):
    @abstractmethod
    async def applied_position(self, guild_id: str) -> int: ...
