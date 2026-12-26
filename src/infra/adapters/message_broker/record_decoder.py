from dataclasses import dataclass

from confluent_kafka import Message

from src.application.command.validator import valid_id
from src.infra.adapters.inbox_outbox.convertors.contracts import IntegrationEventTypeMap
from src.infra.adapters.inbox_outbox.exception.integration import (
    IntegrationEventNotRegisteredException,
)
from src.infra.adapters.message_broker.exception import InvalidKafkaRecordException
from src.infra.adapters.message_broker.headers import CollectorHeadersValidator
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.adapters.message_broker.schema_registry import SchemaRegistryCodec
from src.infra.adapters.message_broker.topology import KafkaRoutes


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CollectorRecordDecoder:
    _contracts: IntegrationEventTypeMap
    _router: KafkaEventRouter
    _codec: SchemaRegistryCodec
    _headers: CollectorHeadersValidator
    _routes: KafkaRoutes

    async def decode(self, record: Message) -> BaseIntegrationEvent:
        topic = record.topic()
        body = record.value()
        key = record.key()

        if (
            record.error() is not None
            or not topic
            or not isinstance(body, bytes)
            or not isinstance(key, bytes)
        ):
            raise InvalidKafkaRecordException()

        logical = self._routes.logical(topic)
        headers = self._headers.validate(record)

        try:
            contract = self._contracts.get(
                headers.source_context, headers.event_type, headers.event_version
            )
        except IntegrationEventNotRegisteredException:
            raise IntegrationEventNotRegisteredException(
                event_name="Collector"
            ) from None

        event = await self._codec.decode(topic, body, contract)

        if (
            event.source_context != headers.source_context
            or event.event_type != headers.event_type
            or event.event_version != headers.event_version
            or event.event_id != headers.event_id
            or not isinstance(
                event, (DirectoryObservation, CollectionCoverageChangedIntegrationEvent)
            )
            or not valid_id(event.guild_id)
            or type(event.stream_position) is not int
            or not 0 <= event.stream_position < 2**64
            or (isinstance(event, DirectoryObservation) and event.stream_position == 0)
        ):
            raise InvalidKafkaRecordException()

        expected_topic, expected_key = self._router.route(event)

        if logical != expected_topic or key != expected_key.encode():
            raise InvalidKafkaRecordException()

        return event
