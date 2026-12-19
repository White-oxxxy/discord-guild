from dataclasses import dataclass

from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.observations.coverage.handler import CoverageChangedHandler
from src.infra.adapters.observations.member.handler import MemberObservedHandler
from src.infra.adapters.observations.member_audit.handler import (
    MemberAuditObservedHandler,
)
from src.infra.adapters.observations.role.handler import RoleObservedHandler


@dataclass(
    slots=True,
    kw_only=True,
)
class DirectoryObservationHandler:
    _member: MemberObservedHandler
    _member_audit: MemberAuditObservedHandler
    _role: RoleObservedHandler
    _coverage: CoverageChangedHandler

    async def handle(self, event: BaseIntegrationEvent) -> None:
        match event:
            case GuildMemberObservedIntegrationEvent():
                await self._member.handle(event)

            case GuildMemberAuditObservedIntegrationEvent():
                await self._member_audit.handle(event)

            case GuildRoleObservedIntegrationEvent():
                await self._role.handle(event)

            case CollectionCoverageChangedIntegrationEvent():
                await self._coverage.handle(event)

            case _:
                raise InboxMessageRejectedException(event_id=event.event_id)
