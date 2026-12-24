from dataclasses import asdict

from sqlalchemy import Insert, insert

from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord, QuarantineStatus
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


def rejected_record() -> Insert:
    return insert(KafkaQuarantineModel).values(
        **asdict(kafka_record()),
        error_code="invalid_payload",
        status=QuarantineStatus.MANUAL,
    )
