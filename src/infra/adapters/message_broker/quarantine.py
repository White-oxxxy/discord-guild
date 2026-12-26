from dataclasses import dataclass
from datetime import timedelta

from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageConflictException,
)
from src.infra.adapters.inbox_outbox.exception.integration import (
    IntegrationEventConversionException,
    IntegrationEventNotRegisteredException,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantineAdmissionException,
)
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    ProcessingBarrier,
    QuarantineStatus,
)
from src.infra.adapters.message_broker.exception import (
    InvalidKafkaHeadersException,
    InvalidKafkaRecordException,
    SchemaNotFoundException,
    UnsupportedKafkaHeadersVersionException,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
)
from src.infra.adapters.message_broker.settings import QuarantineRetrySettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineRetryPolicy:
    _settings: QuarantineRetrySettings

    @staticmethod
    def barrier(event: BaseIntegrationEvent | None) -> ProcessingBarrier:
        if isinstance(event, DirectoryObservation):
            return ProcessingBarrier(
                scope=BarrierScope.GUILD,
                guild_id=event.guild_id,
                first_blocked_position=event.stream_position,
            )

        return ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True)

    @staticmethod
    def initial_status(error: Exception) -> QuarantineStatus | None:
        if isinstance(
            error,
            (
                InvalidKafkaHeadersException,
                InvalidKafkaRecordException,
                UnsupportedKafkaHeadersVersionException,
                IntegrationEventConversionException,
                InboxMessageConflictException,
                QuarantineAdmissionException,
            ),
        ):
            return QuarantineStatus.MANUAL

        missing_schema = (
            isinstance(error, SchemaNotFoundException)
            and error.http_status_code == 404
            and error.error_code == 40403
        )

        if not missing_schema and not isinstance(
            error, IntegrationEventNotRegisteredException
        ):
            return None

        return QuarantineStatus.WAITING

    def classify(self, error: Exception, *, attempts: int) -> QuarantineStatus | None:
        status = self.initial_status(error)

        if status is not QuarantineStatus.WAITING:
            return status

        if attempts + 1 >= self._settings.max_attempts:
            return QuarantineStatus.MANUAL

        return QuarantineStatus.WAITING

    def delay(self, *, attempts: int) -> timedelta:
        maximum = self._settings.max_delay_seconds
        exponent = min(attempts, maximum.bit_length())
        delay = min(self._settings.initial_delay_seconds * 2**exponent, maximum)

        return timedelta(seconds=delay)
