from dataclasses import dataclass
from decimal import Decimal
from typing import override

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.history_position_allocator import HistoryPositionAllocator
from src.infra.adapters.history.exception import InvalidHistoryPositionCountException
from src.infra.adapters.log.context import LogContext
from src.infra.db.models.history import HistoryPositionModel


@dataclass
class SQLAlchemyHistoryPositionAllocator(HistoryPositionAllocator):
    _session: AsyncSession

    @override
    async def allocate(self, guild_id: str, count: int) -> range:
        if type(count) is not int or count < 1:
            raise InvalidHistoryPositionCountException()

        with LogContext(operation="history_positions.allocate", guild_id=guild_id):
            statement = insert(HistoryPositionModel).values(
                guild_id=guild_id,
                last_position=Decimal(count),
            )
            statement = statement.on_conflict_do_update(
                index_elements=[HistoryPositionModel.guild_id],
                set_={
                    "last_position": HistoryPositionModel.last_position
                    + statement.excluded.last_position,
                },
            )

            result = await self._session.execute(
                statement.returning(HistoryPositionModel.last_position)
            )
            last = int(result.scalar_one())

            return range(last - count + 1, last + 1)
