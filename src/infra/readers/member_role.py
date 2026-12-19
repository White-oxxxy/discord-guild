from dataclasses import dataclass
from typing import override

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.application.ports.readers.member_role.reader import MemberRoleReader
from src.domain.event.role import GuildRoleDeletedDomainEvent
from src.domain.event_store.base import AggregateType, StreamKey
from src.domain.values.entity import EntityIdValue
from src.domain.values.guild_role.base import RoleKey
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.models.member_role import ActiveMemberRoleModel


@dataclass(
    slots=True,
    kw_only=True,
)
class SQLAlchemyMemberRoleReader(MemberRoleReader):
    _session: AsyncSession

    @override
    async def active_members(self, key: RoleKey) -> list[EntityIdValue]:
        statement = (
            select(ActiveMemberRoleModel.aggregate_id)
            .where(
                ActiveMemberRoleModel.guild_id == key.guild_id.value,
                ActiveMemberRoleModel.role_id == key.role_id.value,
            )
            .order_by(ActiveMemberRoleModel.aggregate_id)
        )
        identities = await self._session.scalars(statement)

        return [EntityIdValue(identity) for identity in identities]

    @override
    async def has_deleted_role(
        self,
        guild_id: str,
        role_ids: tuple[str, ...],
    ) -> bool:
        keys = [
            AggregateStreamModelConvertor.encode_key(
                StreamKey(
                    aggregate_type=AggregateType.GUILD_ROLE,
                    guild_id=guild_id,
                    entity_id=role_id,
                )
            )
            for role_id in role_ids
        ]
        statement = (
            select(AggregateStreamModel.aggregate_id)
            .join(DomainEventModel)
            .where(
                AggregateStreamModel.aggregate_type == AggregateType.GUILD_ROLE.value,
                AggregateStreamModel.stream_key.in_(keys),
                DomainEventModel.aggregate_version
                == AggregateStreamModel.current_version,
                DomainEventModel.event_type == GuildRoleDeletedDomainEvent.event_name,
            )
            .limit(1)
        )

        return await self._session.scalar(statement) is not None
