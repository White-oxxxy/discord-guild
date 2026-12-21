from dataclasses import dataclass

from src.application.command.member.confirm_member_presence.handler import (
    ConfirmMemberPresenceHandler,
)
from src.application.command.member.exception import CommandHandlerMemberException
from src.application.command.member.register_member_evidence.handler import (
    RegisterMemberEvidenceHandler,
)
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.inbox_outbox.subscriptions import InboxSubscriptionPolicy
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.member.factory import MemberCommandFactory
from src.infra.projections.directory import (
    DirectoryDelivery,
    DirectoryPositionProjection,
)


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberEvidenceObservedHandler:
    _factory: MemberCommandFactory
    _positions: DirectoryPositionProjection
    _register: RegisterMemberEvidenceHandler
    _confirm: ConfirmMemberPresenceHandler

    async def handle(self, event: BaseIntegrationEvent) -> None:
        if not InboxSubscriptionPolicy.requires_evidence(event):
            raise InboxMessageRejectedException(event_id=event.event_id)

        command = self._factory.to_command(event)

        order = await self._positions.reserve_evidence(event)

        if order is DirectoryDelivery.DUPLICATE:
            return

        try:
            await self._register.handle(command)

            if order is DirectoryDelivery.SECOND:
                await self._confirm.handle(command)

        except CommandHandlerMemberException as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
