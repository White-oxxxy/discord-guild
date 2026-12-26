from abc import abstractmethod
from uuid import UUID

from src.application.ports.readers.base import Reader
from src.domain.values.entity import EntityIdValue


class DirectoryPositionReader(Reader):
    @abstractmethod
    async def applied_position(self, guild_id: str) -> int: ...

    @abstractmethod
    async def confirmed_position(self, guild_id: str) -> int | None: ...

    @abstractmethod
    async def latest_member_position(self, guild_id: str, user_id: str) -> int: ...

    @abstractmethod
    async def clear_member_interval(
        self,
        guild_id: str,
        user_id: str,
        *,
        after: int,
        before: int,
        evidence_id: UUID | None = None,
    ) -> bool: ...

    @abstractmethod
    async def single_member_audit(
        self,
        guild_id: str,
        user_id: str,
        *,
        after: int,
        before: int,
    ) -> EntityIdValue | None: ...

    @abstractmethod
    async def latest_role_position(self, guild_id: str, role_id: str) -> int: ...
