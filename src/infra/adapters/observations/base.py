from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.discord import (
    DiscordObservation,
)


class ObservationValidator:
    @staticmethod
    def validate_metadata(event: DiscordObservation) -> None:
        if (
            event.source_context != "Collector"
            or event.event_version != 1
            or event.aggregate_type != "DiscordObservation"
            or event.aggregate_id != str(event.observation_id)
            or event.aggregate_version is not None
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)
