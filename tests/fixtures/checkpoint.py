import pytest
from dishka import AsyncContainer

from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint
from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.db.session import WriteSession
from tests.factories.quarantine_record import kafka_record


@pytest.fixture
async def acquired_checkpoint(queue_request: AsyncContainer) -> KafkaCheckpoint:
    session = await queue_request.get(WriteSession)
    store = await queue_request.get(KafkaCheckpointStore)
    source = KafkaCheckpointConvertor.to_partition(kafka_record())

    async with session.begin():
        initial = await store.initialize(source)
        return await store.acquire(initial)
