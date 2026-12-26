from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta

from sqlalchemy import Insert, insert

from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    KafkaRecord,
    ProcessingBarrier,
    QuarantineEntry,
    QuarantineStatus,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
)
from src.infra.db.models.quarantine import KafkaQuarantineModel


def kafka_record() -> KafkaRecord:
    return KafkaRecord(
        cluster_id="cluster",
        topic_id="generation",
        topic="observations",
        consumer_group="guild",
        partition=0,
        offset=0,
        key=None,
        headers=b"\xff\x00",
        payload=b"",
    )


async def register_due(quarantine: Quarantine, record: KafkaRecord) -> QuarantineEntry:
    return await quarantine.register(
        record,
        error_code="schema",
        barriers=(
            ProcessingBarrier(
                scope=BarrierScope.GUILD, guild_id="11", first_blocked_position=1
            ),
        ),
        next_attempt_at=datetime.now(UTC) - timedelta(minutes=1),
    )


def rejected_record() -> Insert:
    return insert(KafkaQuarantineModel).values(
        **asdict(kafka_record()),
        error_code="invalid_payload",
        status=QuarantineStatus.MANUAL,
    )


async def admit_observation(
    quarantine: Quarantine,
    event: DirectoryObservation,
    *,
    offset: int = 0,
    barriers: tuple[ProcessingBarrier, ...] | None = None,
) -> QuarantineEntry:
    if barriers is None:
        barriers = (
            ProcessingBarrier(
                scope=BarrierScope.GUILD,
                guild_id=event.guild_id,
                first_blocked_position=event.stream_position,
            ),
        )

    entry = await quarantine.register(
        replace(kafka_record(), offset=offset), error_code="conflict", barriers=barriers
    )
    await quarantine.admit(entry, event=event)

    saved = await quarantine.get(entry.id)
    assert saved is not None

    return saved
