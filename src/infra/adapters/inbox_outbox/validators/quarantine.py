from datetime import datetime, timedelta

from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineRegistrationException,
    QuarantineSourceException,
)
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    KafkaRecord,
    ProcessingBarrier,
)


class KafkaRecordValidator:
    @staticmethod
    def validate(record: KafkaRecord) -> None:
        if not record.cluster_id.strip() or not record.topic_id.strip():
            raise QuarantineSourceException()

        if (
            not record.topic.strip()
            or not record.consumer_group.strip()
            or not 0 <= record.partition < 2**31
            or not 0 <= record.offset < 2**63
        ):
            raise InvalidQuarantineRegistrationException()


class QuarantineRegistrationValidator:
    @staticmethod
    def validate(
        record: KafkaRecord,
        error_code: str,
        barriers: tuple[ProcessingBarrier, ...],
        next_attempt_at: datetime | None,
        retry_after: timedelta | None = None,
    ) -> None:
        KafkaRecordValidator.validate(record)

        if (
            not error_code.strip()
            or not barriers
            or (next_attempt_at is not None and next_attempt_at.utcoffset() is None)
            or (
                retry_after is not None
                and (next_attempt_at is not None or retry_after <= timedelta())
            )
        ):
            raise InvalidQuarantineRegistrationException()

        targets = set()
        for barrier in barriers:
            if barrier.awaiting_route and (
                barrier.scope is not BarrierScope.PARTITION or len(barriers) != 1
            ):
                raise InvalidQuarantineRegistrationException()

            target = (barrier.scope, barrier.guild_id)
            if target in targets:
                raise InvalidQuarantineRegistrationException()

            targets.add(target)
            position = barrier.first_blocked_position

            if barrier.scope is BarrierScope.GUILD:
                if not barrier.guild_id or not barrier.guild_id.strip():
                    raise InvalidQuarantineRegistrationException()

                if position is not None and not 1 <= position < 2**64:
                    raise InvalidQuarantineRegistrationException()

            elif barrier.guild_id is not None or position is not None:
                raise InvalidQuarantineRegistrationException()
