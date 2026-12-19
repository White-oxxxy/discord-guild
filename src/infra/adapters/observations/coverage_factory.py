from dataclasses import dataclass

from src.application.command.coverage.observe_coverage.command import (
    ObserveCoverageCommand,
)
from src.domain.values.exception import ValueObjectException
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.observations.coverage_convertor import (
    CoverageObservationConvertor,
)
from src.infra.adapters.observations.coverage_validator import (
    CoverageObservationValidator,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CoverageCommandFactory:
    _validator: CoverageObservationValidator
    _convertor: CoverageObservationConvertor

    def to_command(self, event: BaseIntegrationEvent) -> ObserveCoverageCommand:
        observation = self._validator.validate(event)

        try:
            return self._convertor.to_command(observation)

        except (ValueObjectException, ValueError) as err:
            raise InboxMessageRejectedException(event_id=event.event_id) from err
