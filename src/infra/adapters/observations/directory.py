from dataclasses import dataclass

from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.observations.coverage import CoverageChangedHandler
from src.infra.adapters.observations.member import MemberObservedHandler


@dataclass(
    slots=True,
    kw_only=True,
)
class DirectoryObservationHandler:
    _member: MemberObservedHandler
    _coverage: CoverageChangedHandler

    async def handle(self, event: BaseIntegrationEvent) -> None:
        match event:
            case GuildMemberObservedIntegrationEvent():
                await self._member.handle(event)

            case CollectionCoverageChangedIntegrationEvent():
                await self._coverage.handle(event)

            case _:
                raise InboxMessageRejectedException(event_id=event.event_id)
