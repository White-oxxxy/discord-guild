from dataclasses import dataclass

from sqlalchemy import delete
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
            event.role_id: event
            for event in events
            if isinstance(event, MemberRoleDomainEvent)
        }

        if not latest:
            return

        first = next(iter(latest.values()))
        guild_id = first.observation.key.guild_id.value
        aggregate_id = first.aggregate_id.value
        added = [
            role.value
            for role, event in latest.items()
            if isinstance(
                event, (MemberRoleDiscoveredDomainEvent, MemberRoleAssignedDomainEvent)
            )
        ]
        removed = {role.value for role in latest}.difference(added)

        if removed:
            await self._session.execute(
                delete(ActiveMemberRoleModel).where(
                    ActiveMemberRoleModel.guild_id == guild_id,
                    ActiveMemberRoleModel.role_id.in_(removed),
                    ActiveMemberRoleModel.aggregate_id == aggregate_id,
                )
            )

        if added:
            await self._session.execute(
                insert(ActiveMemberRoleModel).on_conflict_do_nothing(),
                [
                    {
                        "guild_id": guild_id,
                        "role_id": role_id,
                        "aggregate_id": aggregate_id,
                    }
                    for role_id in added
                ],
            )
