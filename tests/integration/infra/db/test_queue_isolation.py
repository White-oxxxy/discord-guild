import pytest
from dishka import AsyncContainer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.event_store.processor import MemberReassessmentProcessor
from src.infra.db.models.base import BaseModel
from src.infra.db.models.member_reassessment import ReassessmentJobStatus
from tests.fixtures.member_reassessment import prepare_reassessment, process_ready_job


@pytest.mark.parametrize("process", [False, True])
async def test_queue_starts_empty(
    queue_request: AsyncContainer,
    migration_engine: AsyncEngine,
    process: bool,
) -> None:
    async with migration_engine.connect() as connection:
        for table in BaseModel.metadata.sorted_tables:
            rows = await connection.execute(select(table).limit(1))
            assert rows.first() is None, table.name

    await prepare_reassessment(queue_request, "11")

    if process:
        processor = await queue_request.get(MemberReassessmentProcessor)
        assert await process_ready_job(processor) is ReassessmentJobStatus.COMPLETED
