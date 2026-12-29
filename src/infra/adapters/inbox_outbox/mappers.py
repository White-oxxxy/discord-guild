from dataclasses import dataclass

from src.domain.event.base import DomainEvent
from src.infra.adapters.inbox_outbox.convertors.domain import (
    DomainEventIntegrationEventConvertor,
)
from src.infra.adapters.inbox_outbox.convertors.inbox import (
    IntegrationEventInboxMessageConvertor,
)
from src.infra.adapters.inbox_outbox.convertors.integration import (
    IntegrationEventMessageConvertor,
)
from src.infra.adapters.inbox_outbox.convertors.outbox.integration import (
    OutboxMessageIntegrationEventConvertor,
)
from src.infra.adapters.inbox_outbox.message import (
    InboxMessage,
    InboxSubscription,
    OutboxMessage,
)
from src.infra.adapters.inbox_outbox.validators.integration import (
    IntegrationEventValidator,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxEventMapper:
    _validator: IntegrationEventValidator
    _incoming: IntegrationEventInboxMessageConvertor
    _events: IntegrationEventMessageConvertor

    def to_message(
        self,
        event: BaseIntegrationEvent,
        *,
        subscription: InboxSubscription,
    ) -> InboxMessage:
        self._validator.validate(event)

        return self._incoming.to_message(event, subscription)

    def to_event(self, message: InboxMessage) -> BaseIntegrationEvent:
        event = self._events.to_event(message, self._validator.resolve(message))
        self._validator.validate_payload(event)

        return event


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class OutboxEventMapper:
    _domain: DomainEventIntegrationEventConvertor
    _validator: IntegrationEventValidator
    _outgoing: OutboxMessageIntegrationEventConvertor
    _events: IntegrationEventMessageConvertor

    def to_integration_event(
        self, event: DomainEvent | BaseIntegrationEvent
    ) -> BaseIntegrationEvent:
        if isinstance(event, DomainEvent):
            return self._domain.to_integration_event(event)

        return event

    def to_message(self, event: DomainEvent | BaseIntegrationEvent) -> OutboxMessage:
        event = self.to_integration_event(event)
        self._validator.validate(event, outgoing=True)

        return self._outgoing.to_message(event)

    def to_event(self, message: OutboxMessage) -> BaseIntegrationEvent:
        event = self._events.to_event(message, self._validator.resolve(message))
        self._validator.validate_payload(event)

        return event
