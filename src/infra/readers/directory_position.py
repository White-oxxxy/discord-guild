from dataclasses import dataclass
from typing import override

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.infra.db.models.directory import DirectoryProgressModel


@dataclass(
    slots=True,
    kw_only=True,
)
class SQLAlchemyDirectoryPositionReader(DirectoryPositionReader):
    _session: AsyncSession

    @override
    async def applied_position(self, guild_id: str) -> int:
        statement = select(DirectoryProgressModel.applied_position).where(
            DirectoryProgressModel.guild_id == guild_id
        )
        position = await self._session.scalar(statement)

        return int(position) if position is not None else 0
