from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineRegistrationException,
    QuarantineSourceException,
)
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, ProcessingBarrier
from src.infra.adapters.inbox_outbox.validators.quarantine import (
    QuarantineRegistrationValidator,
)
from tests.factories.quarantine_record import kafka_record


@pytest.mark.parametrize("cluster, topic", [("", "topic"), ("cluster", " ")])
def test_registration_requires_source_identity(cluster: str, topic: str) -> None:
    record = replace(kafka_record(), cluster_id=cluster, topic_id=topic)
    barrier = ProcessingBarrier(scope=BarrierScope.STREAM)

    with pytest.raises(QuarantineSourceException):
        QuarantineRegistrationValidator.validate(record, "invalid", (barrier,), None)


@pytest.mark.parametrize(
    "barriers",
    [
        (),
        (ProcessingBarrier(scope=BarrierScope.GUILD),),
        (ProcessingBarrier(scope=BarrierScope.STREAM, guild_id="1"),),
        (ProcessingBarrier(scope=BarrierScope.PARTITION, first_blocked_position=1),),
        (
            ProcessingBarrier(
                scope=BarrierScope.GUILD, guild_id="1", first_blocked_position=0
            ),
        ),
        (
            ProcessingBarrier(
                scope=BarrierScope.GUILD, guild_id="1", first_blocked_position=2**64
            ),
        ),
        (ProcessingBarrier(scope=BarrierScope.STREAM),) * 2,
        (ProcessingBarrier(scope=BarrierScope.STREAM, awaiting_route=True),),
        (
            ProcessingBarrier(
                scope=BarrierScope.GUILD, guild_id="11", awaiting_route=True
            ),
        ),
        (
            ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True),
            ProcessingBarrier(scope=BarrierScope.STREAM),
        ),
        (
            ProcessingBarrier(scope=BarrierScope.GUILD, guild_id="1"),
            ProcessingBarrier(
                scope=BarrierScope.GUILD, guild_id="1", first_blocked_position=1
            ),
        ),
    ],
)
def test_invalid_barriers_rejected_before_write(
    barriers: tuple[ProcessingBarrier, ...],
) -> None:
    with pytest.raises(InvalidQuarantineRegistrationException):
        QuarantineRegistrationValidator.validate(
            kafka_record(), "invalid", barriers, None
        )


@pytest.mark.parametrize(
    "delay,scheduled",
    [(0, None), (-1, None), (1, datetime(2026, 1, 1, tzinfo=UTC))],
)
def test_registration_requires_one_positive_retry_delay(
    delay: int, scheduled: datetime | None
) -> None:
    barrier = ProcessingBarrier(scope=BarrierScope.PARTITION, awaiting_route=True)

    with pytest.raises(InvalidQuarantineRegistrationException):
        QuarantineRegistrationValidator.validate(
            kafka_record(), "schema", (barrier,), scheduled, timedelta(seconds=delay)
        )


def test_record_repr_excludes_binary_data() -> None:
    record = replace(
        kafka_record(),
        headers=b"private-header",
        payload=b"private-payload",
        key=b"private-key",
    )

    assert "private" not in repr(record)
