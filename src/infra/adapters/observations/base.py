from uuid import UUID

from src.application.command.validator import utc
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.discord import (
    DiscordObservation,
)


class ObservationValidator:
    def validate_metadata(self, event: DiscordObservation) -> None:
        if (
            event.source_context != "Collector"
            or type(event.event_version) is not int
            or event.event_version != 1
            or not isinstance(event.event_id, UUID)
            or not event.event_id.int
            or not utc(event.accurate_at)
            or event.aggregate_type != "DiscordObservation"
            or event.aggregate_id != str(event.observation_id)
            or event.aggregate_version is not None
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)
