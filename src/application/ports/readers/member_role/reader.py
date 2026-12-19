from abc import abstractmethod

from src.application.ports.readers.base import Reader
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild_role.base import RoleKey


class MemberRoleReader(Reader):
    @abstractmethod
    async def active_members(self, key: RoleKey) -> list[EntityIdValue]: ...

    @abstractmethod
    async def has_deleted_role(
        self,
        guild_id: str,
        role_ids: tuple[str, ...],
    ) -> bool: ...
