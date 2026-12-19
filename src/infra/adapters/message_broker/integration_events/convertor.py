from adaptix import Chain, Retort, dumper

from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


class IntegrationEventConvertor:
    retort: Retort = Retort(
        recipe=[
            dumper(tuple, list, chain=Chain.LAST),
        ],
    )

    @staticmethod
    def to_dict(event: BaseIntegrationEvent) -> dict[str, object]:
        return IntegrationEventConvertor.retort.dump(event)

    @staticmethod
    def from_dict[T: BaseIntegrationEvent](
        data: dict[str, object],
        event_type: type[T],
    ) -> T:
        event: T = IntegrationEventConvertor.retort.load(data, event_type)

        return event
