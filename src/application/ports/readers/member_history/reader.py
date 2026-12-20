from abc import abstractmethod

from src.application.dto.history import MemberHistoryRevision
from src.application.ports.readers.base import Reader


class MemberHistoryReader(Reader):
    @abstractmethod
    async def latest_position(self, guild_id: str) -> int: ...

    @abstractmethod
    async def read_page(
        self,
        guild_id: str,
        *,
        after: int,
        through: int,
        limit: int,
    ) -> list[MemberHistoryRevision]: ...
