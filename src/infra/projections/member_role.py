from dataclasses import dataclass
from itertools import batched

from sqlalchemy import delete, tuple_
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.event.base import DomainEvent
from src.domain.event.member import (
    MemberRoleAssignedDomainEvent,
    MemberRoleDiscoveredDomainEvent,
    MemberRoleDomainEvent,
)
from src.infra.db.models.member_role import ActiveMemberRoleModel


@dataclass(
    slots=True,
    kw_only=True,
)
class ActiveMemberRoleProjection:
    _session: AsyncSession

    async def apply(self, events: list[DomainEvent]) -> None:
        latest = {
            (
                event.observation.key.guild_id.value,
                event.role_id.value,
                event.aggregate_id.value,
            ): event
            for event in events
            if isinstance(event, MemberRoleDomainEvent)
        }
        added = []
        removed = []

        for key, event in latest.items():
            guild_id, role_id, aggregate_id = key

            if isinstance(
                event, (MemberRoleDiscoveredDomainEvent, MemberRoleAssignedDomainEvent)
            ):
                added.append(
                    {
                        "guild_id": guild_id,
                        "role_id": role_id,
                        "aggregate_id": aggregate_id,
                    }
                )
            else:
                removed.append(key)

        role = ActiveMemberRoleModel

        for batch in batched(removed, 500):
            await self._session.execute(
                delete(role)
                .where(
                    tuple_(role.guild_id, role.role_id, role.aggregate_id).in_(batch)
                )
                .execution_options(synchronize_session=False)
            )

        if added:
            await self._session.execute(insert(role).on_conflict_do_nothing(), added)
