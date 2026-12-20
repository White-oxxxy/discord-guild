from abc import abstractmethod

from src.application.ports.readers.base import Reader


class DirectoryPositionReader(Reader):
    @abstractmethod
    async def applied_position(self, guild_id: str) -> int: ...

    @abstractmethod
    async def latest_member_position(self, guild_id: str, user_id: str) -> int: ...

    @abstractmethod
    async def latest_role_position(self, guild_id: str, role_id: str) -> int: ...
