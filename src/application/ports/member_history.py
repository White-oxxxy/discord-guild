from abc import ABC, abstractmethod
from collections.abc import Sequence
from uuid import UUID

from src.application.dto.history import MemberHistoryRevision


class MemberHistory(ABC):
    @abstractmethod
    async def get(
        self,
        guild_id: str,
        fact_id: UUID,
        *,
        revision: int | None = None,
    ) -> MemberHistoryRevision | None: ...

    @abstractmethod
    async def append(self, revisions: Sequence[MemberHistoryRevision]) -> None: ...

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
