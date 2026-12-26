from collections.abc import Callable
from datetime import UTC, datetime
from functools import cache

from adaptix import P, Retort, dumper, name_mapping
from adaptix.load_error import LoadError

from src.infra.adapters.inbox_outbox.exception.integration import (
    IntegrationEventConversionException,
)
from src.infra.adapters.inbox_outbox.message import InboxMessage, OutboxMessage
from src.infra.adapters.inbox_outbox.validators.integration import INTEGRATION_METADATA
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.convertor import (
    IntegrationEventConvertor,
)


class IntegrationEventMessageConvertor:
    @staticmethod
    def _event_time(value: datetime) -> str:
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)

        return value.isoformat()

    _retort: Retort = IntegrationEventConvertor.retort.extend(
        recipe=[
            name_mapping(
                InboxMessage,
                skip=["id", "subscription", "status", "processed_at"],
                map={"created_at": "accurate_at"},
                extra_out="payload",
            ),
            name_mapping(
                OutboxMessage,
                skip=["id", "status", "published_at"],
                map={"created_at": "accurate_at"},
                extra_out="payload",
            ),
            dumper(
                P[InboxMessage].created_at | P[OutboxMessage].created_at, _event_time
            ),
        ],
    )

    @staticmethod
    @cache
    def _payload_dumper(
        event_class: type[BaseIntegrationEvent],
    ) -> Callable[[BaseIntegrationEvent], dict[str, object]]:
        retort = IntegrationEventConvertor.retort.extend(
            recipe=[name_mapping(event_class, skip=INTEGRATION_METADATA)],
        )

        return retort.get_dumper(event_class)

    @staticmethod
    def payload(event: BaseIntegrationEvent) -> dict[str, object]:
        try:
            dump = IntegrationEventMessageConvertor._payload_dumper(type(event))

            return dump(event)

        except Exception as err:
            raise IntegrationEventConversionException(event_id=event.event_id) from err

    @staticmethod
    def to_event(
        message: InboxMessage | OutboxMessage,
        event_type: type[BaseIntegrationEvent],
    ) -> BaseIntegrationEvent:
        try:
            data: dict[str, object] = IntegrationEventMessageConvertor._retort.dump(
                message
            )

            return IntegrationEventConvertor.from_dict(data, event_type)

        except LoadError as err:
            raise IntegrationEventConversionException(
                event_id=message.event_id
            ) from err
