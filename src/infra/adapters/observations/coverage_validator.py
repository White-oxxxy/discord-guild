from src.application.command.validator import utc
from src.domain.validators.values import non_blank
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
    HistoryGap,
    HistoryGapInterval,
)


class CoverageObservationValidator:
    @staticmethod
    def validate(
        event: BaseIntegrationEvent,
    ) -> CollectionCoverageChangedIntegrationEvent:
        if (
            not isinstance(event, CollectionCoverageChangedIntegrationEvent)
            or event.source_context != "Collector"
            or event.event_type != "collection.coverage.changed"
            or type(event.event_version) is not int
            or event.event_version != 1
            or event.aggregate_type != "CollectionCoverage"
            or not non_blank(event.aggregate_id)
            or not utc(event.accurate_at)
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)

        gap = event.gap

        if gap is not None and (
            not isinstance(gap, HistoryGap)
            or not isinstance(gap.remaining, tuple)
            or not all(
                isinstance(interval, HistoryGapInterval) for interval in gap.remaining
            )
        ):
            raise InboxMessageRejectedException(event_id=event.event_id)

        return event
