from dataclasses import dataclass
from typing import override

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.readers.directory_position.reader import (
    DirectoryPositionReader,
)
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)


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

    @override
    async def latest_member_position(self, guild_id: str, user_id: str) -> int:
        return await self._latest(guild_id, "guild.member.observed", user_id)

    @override
    async def latest_role_position(self, guild_id: str, role_id: str) -> int:
        return await self._latest(guild_id, "guild.role.observed", role_id)

    async def _latest(self, guild_id: str, event_type: str, entity_id: str) -> int:
        receipt = DirectoryObservationModel
        statement = (
            select(receipt.stream_position)
            .where(
                receipt.guild_id == guild_id,
                receipt.event_type == event_type,
                receipt.entity_id == entity_id,
            )
            .order_by(receipt.stream_position.desc())
            .limit(1)
        )
        position = await self._session.scalar(statement)

        return int(position) if position is not None else 0
