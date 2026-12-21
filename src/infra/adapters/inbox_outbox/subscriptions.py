from typing import TypeGuard

from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)


class InboxSubscriptionPolicy:
    @staticmethod
    def requires_evidence(
        event: BaseIntegrationEvent,
    ) -> TypeGuard[GuildMemberObservedIntegrationEvent]:
        return (
            isinstance(event, GuildMemberObservedIntegrationEvent)
            and event.action in ("add", "update", "snapshot")
            and event.joined_at is not None
        )

    @classmethod
    def subscriptions(
        cls, event: BaseIntegrationEvent, requested: InboxSubscription
    ) -> tuple[InboxSubscription, ...]:
        if requested is InboxSubscription.COMMAND and cls.requires_evidence(event):
            return requested, InboxSubscription.EVIDENCE

        return (requested,)
