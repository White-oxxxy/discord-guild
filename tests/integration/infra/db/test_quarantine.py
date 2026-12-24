import asyncio
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from alembic.util.exc import CommandError
from sqlalchemy import delete, insert, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, QuarantineStatus
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from tests.factories.quarantine_record import rejected_record


async def test_quarantine_upgrade_and_guarded_downgrade(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0021")
    await asyncio.to_thread(command.upgrade, config, "0022")

    async with migration_engine.begin() as connection:
        await connection.execute(rejected_record())

    with pytest.raises(CommandError, match="nonempty Kafka quarantine"):
        await asyncio.to_thread(command.downgrade, config, "0021")

    async with migration_engine.begin() as connection:
        await connection.execute(
            rejected_record().values(topic_id="new", key=b"", payload=None)
        )
        records = await connection.execute(
            select(
                KafkaQuarantineModel.key,
                KafkaQuarantineModel.headers,
                KafkaQuarantineModel.payload,
            ).order_by(KafkaQuarantineModel.topic_id)
        )
        assert records.all() == [(None, b"\xff\x00", b""), (b"", b"\xff\x00", None)]

    with pytest.raises(IntegrityError, match="uq_quarantine_source_position"):
        async with migration_engine.begin() as connection:
            await connection.execute(rejected_record().values(payload=b"changed"))


@pytest.mark.usefixtures("queue_request")
@pytest.mark.parametrize(
    "fields",
    [
        {"status": "waiting"},
        {"next_attempt_at": datetime.now(UTC)},
        {"status": "admitted"},
        {"admitted_event_id": uuid4()},
        {"attempts": -1},
        {"version": -1},
        {"offset": -1},
        {"partition": -1},
        {"topic_id": " "},
        {"status": "unknown"},
    ],
)
async def test_invalid_quarantine_record(
    migration_engine: AsyncEngine, fields: dict[str, object]
) -> None:
    async with migration_engine.connect() as connection:
        with pytest.raises(IntegrityError, match="CHECK constraint"):
            await connection.execute(rejected_record().values(**fields))


@pytest.mark.usefixtures("queue_request")
@pytest.mark.parametrize(
    "fields",
    [
        {"scope": "guild"},
        {"scope": "guild", "scope_key": "1", "first_blocked_position": 0},
        {"scope": "guild", "scope_key": "1", "first_blocked_position": 2**64},
        {"scope": "partition", "scope_key": "1"},
        {"scope": "stream", "first_blocked_position": 1},
    ],
)
async def test_invalid_barrier_rolls_back_rejection(
    migration_engine: AsyncEngine, fields: dict[str, object]
) -> None:
    async with migration_engine.connect() as connection:
        identity = uuid4()

        with pytest.raises(IntegrityError, match="CHECK constraint"):
            async with connection.begin():
                await connection.execute(rejected_record().values(id=identity))
                await connection.execute(
                    insert(InboxProcessingBarrierModel).values(
                        quarantine_id=identity, **fields
                    )
                )

        assert (
            await connection.scalar(
                select(KafkaQuarantineModel.id).where(
                    KafkaQuarantineModel.id == identity
                )
            )
            is None
        )


@pytest.mark.usefixtures("queue_request")
@pytest.mark.parametrize("scope", list(BarrierScope))
async def test_unique_barrier_per_reason_and_target(
    migration_engine: AsyncEngine, scope: BarrierScope
) -> None:
    async with migration_engine.connect() as connection:
        identity = uuid4()
        await connection.execute(rejected_record().values(id=identity))
        barrier = insert(InboxProcessingBarrierModel).values(
            quarantine_id=identity,
            scope=scope,
            scope_key="1" if scope == BarrierScope.GUILD else "",
        )
        await connection.execute(barrier)

        with pytest.raises(IntegrityError, match="uq_inbox_barrier_target"):
            await connection.execute(barrier)


@pytest.mark.usefixtures("queue_request")
async def test_admission_preserves_independent_barriers(
    migration_engine: AsyncEngine,
) -> None:
    async with migration_engine.connect() as connection:
        first, second = uuid4(), uuid4()
        await connection.execute(
            rejected_record().values(
                id=first,
                status=QuarantineStatus.WAITING,
                next_attempt_at=datetime.now(UTC),
            )
        )
        await connection.execute(rejected_record().values(id=second, offset=1))

        barrier = insert(InboxProcessingBarrierModel).values(scope=BarrierScope.GUILD)
        await connection.execute(
            barrier.values(
                quarantine_id=first, scope_key="1", first_blocked_position=2**64 - 1
            )
        )
        await connection.execute(barrier.values(quarantine_id=first, scope_key="2"))
        await connection.execute(barrier.values(quarantine_id=second, scope_key="1"))

        await connection.execute(
            update(KafkaQuarantineModel)
            .where(KafkaQuarantineModel.id == first)
            .values(
                status=QuarantineStatus.ADMITTED,
                admitted_event_id=uuid4(),
                next_attempt_at=None,
            )
        )

        reasons = select(InboxProcessingBarrierModel.quarantine_id).where(
            InboxProcessingBarrierModel.scope_key == "1"
        )
        assert set(await connection.scalars(reasons)) == {first, second}

        await connection.execute(
            delete(InboxProcessingBarrierModel).where(
                InboxProcessingBarrierModel.quarantine_id == first,
                InboxProcessingBarrierModel.scope_key == "1",
            )
        )
        assert (await connection.scalars(reasons)).all() == [second]

        with pytest.raises(IntegrityError, match="foreign key"):
            await connection.execute(
                delete(KafkaQuarantineModel).where(KafkaQuarantineModel.id == first)
            )
