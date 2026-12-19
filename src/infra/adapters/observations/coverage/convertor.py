from adaptix import P
from adaptix.conversion import impl_converter, link, link_function

from src.application.command.coverage.observe_coverage.command import (
    ObserveCoverageCommand,
)
from src.domain.values.coverage.base import (
    GapStatus,
    HistoryCheckpoint,
    HistoryFamily,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)


@impl_converter(recipe=[link(P.aggregate_version, P.collector_version)])
def _checkpoint(
    event: CollectionCoverageChangedIntegrationEvent,
) -> HistoryCheckpoint: ...


class CoverageObservationConvertor:
    @staticmethod
    @impl_converter(
        recipe=[
            link(P.event_id, P.observation_id),
            link(P.activity_family, P.family, coercer=HistoryFamily),
            link_function(_checkpoint, P.checkpoint),
            link(P.status, P.status, coercer=GapStatus),
        ]
    )
    def to_command(
        event: CollectionCoverageChangedIntegrationEvent,
    ) -> ObserveCoverageCommand: ...
