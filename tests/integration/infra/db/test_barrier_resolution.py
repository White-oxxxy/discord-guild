import asyncio
from dataclasses import asdict
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from alembic.util.exc import CommandError
from sqlalchemy import delete, insert, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, QuarantineStatus
from src.infra.db.models.quarantine import (
    InboxBarrierResolutionModel,
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from tests.factories.barrier_review import confirm_review, snapshot_review
from tests.factories.quarantine_record import rejected_record


async def test_migration_keeps_active_barriers_and_protects_resolution_history(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0026")

    blocked = uuid4()
    refusal = uuid4()
    barrier = InboxProcessingBarrierModel
    audit = InboxBarrierResolutionModel

    async with migration_engine.begin() as connection:
        await connection.execute(rejected_record().values(id=refusal))
        await connection.execute(
            insert(barrier).values(
                id=blocked, quarantine_id=refusal, scope=BarrierScope.STREAM
            )
        )

    await asyncio.to_thread(command.upgrade, config, "0027")

    review = snapshot_review()
    request = confirm_review(review)
    decision = insert(audit).values(
        **asdict(review),
        request_id=request.request_id,
        case_id=request.case_id,
        operator_id=uuid4(),
    )

    async with migration_engine.begin() as connection:
        assert await connection.scalar(select(barrier.id)) == blocked
        assert await connection.scalar(select(audit.request_id)) is None
        await connection.execute(decision)

    for invalid in (
        decision.values(request_id=uuid4()),
        decision.values(barrier_id=uuid4()),
        decision.values(
            request_id=uuid4(), barrier_id=uuid4(), scope=BarrierScope.STREAM
        ),
        decision.values(
            request_id=uuid4(), barrier_id=uuid4(), original_event_id=review.event_id
        ),
        decision.values(request_id=uuid4(), barrier_id=uuid4(), stream_position=0),
        decision.values(request_id=uuid4(), barrier_id=uuid4(), evidence_id=uuid4()),
        decision.values(
            request_id=uuid4(), barrier_id=uuid4(), evidence_fact_id=uuid4()
        ),
    ):
        with pytest.raises(IntegrityError):
            async with migration_engine.begin() as connection:
                await connection.execute(invalid)

    with pytest.raises(CommandError, match="Inbox barrier resolutions"):
        await asyncio.to_thread(command.downgrade, config, "0026")

    async with migration_engine.begin() as connection:
        assert await connection.scalar(select(audit.request_id)) == request.request_id
        await connection.execute(delete(audit))

    await asyncio.to_thread(command.downgrade, config, "0026")

    async with migration_engine.connect() as connection:
        assert await connection.scalar(select(barrier.id)) == blocked


async def test_quarantine_review_view_limits_columns_and_preserves_rows_on_downgrade(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0027")
    refusal = uuid4()
    accepted = uuid4()
    admitted_event = uuid4()
    table = KafkaQuarantineModel.__table__
    records = select(table).order_by(table.c.id)

    async with migration_engine.begin() as connection:
        await connection.execute(rejected_record().values(id=refusal, key=b"private"))
        await connection.execute(
            rejected_record().values(
                id=accepted,
                offset=1,
                status=QuarantineStatus.ADMITTED,
                admitted_event_id=admitted_event,
                version=2,
                payload=b"private",
            )
        )
        before = (await connection.execute(records)).all()

    await asyncio.to_thread(command.upgrade, config, "0028")

    async with migration_engine.connect() as connection:
        result = await connection.exec_driver_sql(
            "SELECT * FROM public.inbox_review_quarantine"
        )

        assert tuple(result.keys()) == ("id", "version", "status", "admitted_event_id")
        assert set(result) == {
            (refusal, 0, QuarantineStatus.MANUAL, None),
            (accepted, 2, QuarantineStatus.ADMITTED, admitted_event),
        }

    await asyncio.to_thread(command.downgrade, config, "0027")

    async with migration_engine.connect() as connection:
        view = await connection.exec_driver_sql(
            "SELECT table_name FROM information_schema.views "
            "WHERE table_schema = 'public' AND table_name = 'inbox_review_quarantine'"
        )

        assert view.first() is None
        assert (await connection.execute(records)).all() == before
