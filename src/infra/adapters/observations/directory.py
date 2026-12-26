from dataclasses import dataclass

from src.application.command.directory_sync.check import DirectorySyncCheck
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
    GuildDirectorySyncObservedIntegrationEvent,
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
    GuildRoleObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.observations.base import ObservationValidator
from src.infra.adapters.observations.coverage.handler import (
    CoverageChangedHandler,
    coverage_retry_key,
)
from src.infra.adapters.observations.directory_sync.handler import (
    DirectorySyncObservedHandler,
)
from src.infra.adapters.observations.member.handler import (
    MemberObservedHandler,
    member_retry_key,
)
from src.infra.adapters.observations.member_audit.handler import (
    MemberAuditObservedHandler,
)
from src.infra.adapters.observations.role.handler import RoleObservedHandler
from src.infra.projections.directory import (
    DirectoryDelivery,
    DirectoryPositionProjection,
)


@dataclass(
    slots=True,
    kw_only=True,
)
class DirectoryObservationHandler:
    _metadata: ObservationValidator
    _inbox: Inbox
    _quarantine: Quarantine
    _member: MemberObservedHandler
    _directory_sync: DirectorySyncObservedHandler
    _member_audit: MemberAuditObservedHandler
    _role: RoleObservedHandler
    _coverage: CoverageChangedHandler
    _positions: DirectoryPositionProjection
    _sync_check: DirectorySyncCheck

    async def handle(self, event: BaseIntegrationEvent) -> None:
        if isinstance(event, CollectionCoverageChangedIntegrationEvent):
            await self._coverage.handle(event)
            await self._quarantine.release_coverage(event)
            await self._inbox.requeue_waiting(
                coverage_retry_key(
                    event.guild_id, event.activity_family, event.aggregate_version + 1
                ),
                subscription=InboxSubscription.COMMAND,
            )
            return

        if not isinstance(event, DirectoryObservation):
            raise InboxMessageRejectedException(event_id=event.event_id)

        self._metadata.validate_metadata(event)

        order = await self._positions.delivery_order(event)

        if order is DirectoryDelivery.DUPLICATE:
            return

        match event:
            case GuildMemberObservedIntegrationEvent():
                await self._member.handle(
                    event, confirm_presence=order is DirectoryDelivery.SECOND
                )

            case GuildDirectorySyncObservedIntegrationEvent():
                await self._directory_sync.handle(event)

            case GuildMemberAuditObservedIntegrationEvent():
                await self._member_audit.handle(event)

            case GuildRoleObservedIntegrationEvent():
                await self._role.handle(event)

            case _:
                raise InboxMessageRejectedException(event_id=event.event_id)

        through = await self._positions.apply(event)

        if through is None:
            return

        await self._inbox.requeue_waiting(
            member_retry_key(event.guild_id, through + 1),
            subscription=InboxSubscription.COMMAND,
        )

        completed = (
            isinstance(event, GuildDirectorySyncObservedIntegrationEvent)
            and event.status == "completed"
        )

        if through > event.stream_position or completed:
            await self._sync_check.recheck(
                event.guild_id, event.stream_position, through
            )
