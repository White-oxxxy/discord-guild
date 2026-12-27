from uuid import UUID

from src.application.command.validator import utc
from src.infra.adapters.inbox_outbox.exception.integration import (
    IntegrationEventConversionException,
)
from src.infra.adapters.message_broker.integration_events.guild_history import (
    GuildHistoryIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMembershipEndedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    HistoryCoverageIntegrationEvent,
    HistoryGap,
    HistoryGapInterval,
)


class HistoryEventValidator:
    def validate_departure(self, event: GuildMembershipEndedIntegrationEvent) -> None:
        if event.end_reason == "reconciliation":
            valid = isinstance(event.sync_id, UUID) and event.sync_id.int != 0

        elif event.end_reason == "audit":
            valid = event.sync_id is None and event.left_at is None

        else:
            valid = event.end_reason == "gateway" and event.sync_id is None

        if not valid:
            raise IntegrationEventConversionException(event_id=event.event_id)

    def validate_fact(self, event: GuildHistoryIntegrationEvent) -> None:
        if (
            event.revision < 1
            or event.aggregate_version < 1
            or event.stream_position < 1
            or (event.retracted and event.revision == 1)
            or (
                event.last_confirmed_at is not None
                and event.first_conflicting_at is not None
                and event.last_confirmed_at > event.first_conflicting_at
            )
        ):
            raise IntegrationEventConversionException(event_id=event.event_id)

    def validate_coverage(self, event: HistoryCoverageIntegrationEvent) -> None:
        if (
            type(event.aggregate_version) is not int
            or not 1 <= event.aggregate_version < 2**63
            or type(event.stream_position) is not int
            or not 0 <= event.stream_position < 2**64
            or not utc(event.tracking_started_at)
            or not utc(event.checked_through_at)
            or event.checked_through_at < event.tracking_started_at
        ):
            raise IntegrationEventConversionException(event_id=event.event_id)

        gap = event.gap
        if gap is None:
            return

        if (
            not isinstance(gap, HistoryGap)
            or not isinstance(gap.remaining, tuple)
            or not utc(gap.opened_at)
            or (
                gap.resumed_at is not None
                and (not utc(gap.resumed_at) or gap.resumed_at < gap.opened_at)
            )
        ):
            raise IntegrationEventConversionException(event_id=event.event_id)

        if gap.status == "restored":
            if gap.remaining or gap.resumed_at is None:
                raise IntegrationEventConversionException(event_id=event.event_id)

            return

        if not gap.remaining:
            raise IntegrationEventConversionException(event_id=event.event_id)

        previous_end = gap.opened_at

        for interval in gap.remaining:
            if (
                not isinstance(interval, HistoryGapInterval)
                or not utc(interval.start_at)
                or (interval.end_at is not None and not utc(interval.end_at))
                or previous_end is None
                or interval.start_at < previous_end
                or (
                    interval.end_at is not None and interval.end_at <= interval.start_at
                )
                or (
                    gap.resumed_at is not None
                    and (interval.end_at is None or interval.end_at > gap.resumed_at)
                )
            ):
                raise IntegrationEventConversionException(event_id=event.event_id)

            previous_end = interval.end_at
