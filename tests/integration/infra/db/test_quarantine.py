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
from src.infra.db.models.directory import DirectoryObservationModel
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
        {"scope": "stream", "command_delivery_id": uuid4()},
        {"scope": "guild", "scope_key": "1", "command_delivery_id": uuid4()},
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


async def test_barrier_revision_preserves_existing_progress(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0022")

    async with migration_engine.begin() as connection:
        await connection.exec_driver_sql(
            "INSERT INTO directory_progress (guild_id, applied_position) VALUES ('11', 9)"
        )

    await asyncio.to_thread(command.upgrade, config, "0023")

    async with migration_engine.begin() as connection:
        progress = await connection.exec_driver_sql(
            "SELECT applied_position, barrier_revision FROM directory_progress WHERE guild_id = '11'"
        )
        assert progress.one() == (9, 0)

        identity = await connection.scalar(
            rejected_record().returning(KafkaQuarantineModel.id)
        )
        await connection.execute(
            insert(InboxProcessingBarrierModel).values(
                quarantine_id=identity, scope=BarrierScope.GUILD, scope_key="11"
            )
        )

    with pytest.raises(CommandError, match="Inbox barriers"):
        await asyncio.to_thread(command.downgrade, config, "0022")

    async with migration_engine.begin() as connection:
        await connection.execute(delete(InboxProcessingBarrierModel))

    await asyncio.to_thread(command.downgrade, config, "0022")

    async with migration_engine.connect() as connection:
        progress = await connection.exec_driver_sql(
            "SELECT applied_position FROM directory_progress WHERE guild_id = '11'"
        )
        assert progress.scalar_one() == 9


async def test_delivery_binding_does_not_infer_legacy_admissions(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0023")

    async with migration_engine.begin() as connection:
        identity = await connection.scalar(
            rejected_record()
            .values(status=QuarantineStatus.ADMITTED, admitted_event_id=uuid4())
            .returning(KafkaQuarantineModel.id)
        )
        await connection.execute(
            insert(InboxProcessingBarrierModel).values(
                quarantine_id=identity,
                scope=BarrierScope.GUILD,
                scope_key="11",
                first_blocked_position=1,
            )
        )

    await asyncio.to_thread(command.upgrade, config, "0024")

    barrier = InboxProcessingBarrierModel
    async with migration_engine.begin() as connection:
        saved = await connection.execute(
            select(barrier.quarantine_id, barrier.command_delivery_id)
        )
        assert saved.one() == (identity, None)

        await connection.execute(update(barrier).values(command_delivery_id=uuid4()))

    with pytest.raises(CommandError, match="reference command deliveries"):
        await asyncio.to_thread(command.downgrade, config, "0023")

    async with migration_engine.begin() as connection:
        await connection.execute(update(barrier).values(command_delivery_id=None))

    await asyncio.to_thread(command.downgrade, config, "0023")

    async with migration_engine.connect() as connection:
        assert await connection.scalar(select(barrier.quarantine_id)) == identity


async def test_route_migration_preserves_explicit_partition_barriers(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0024")
    barrier = InboxProcessingBarrierModel

    async with migration_engine.begin() as connection:
        identity = await connection.scalar(
            rejected_record().returning(KafkaQuarantineModel.id)
        )
        await connection.execute(
            insert(barrier).values(
                quarantine_id=identity, scope=BarrierScope.PARTITION, scope_key=""
            )
        )

    await asyncio.to_thread(command.upgrade, config, "0025")

    async with migration_engine.begin() as connection:
        saved = await connection.execute(
            select(barrier.quarantine_id, barrier.awaiting_route)
        )
        assert saved.one() == (identity, False)
        await connection.execute(update(barrier).values(awaiting_route=True))

    with pytest.raises(IntegrityError):
        async with migration_engine.begin() as connection:
            await connection.execute(update(barrier).values(scope=BarrierScope.STREAM))

    with pytest.raises(CommandError, match="await routing"):
        await asyncio.to_thread(command.downgrade, config, "0024")

    async with migration_engine.begin() as connection:
        await connection.execute(update(barrier).values(awaiting_route=False))

    await asyncio.to_thread(command.downgrade, config, "0024")

    async with migration_engine.connect() as connection:
        assert await connection.scalar(select(barrier.quarantine_id)) == identity


async def test_directory_command_migration_preserves_receipts_without_guessing_ids(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0025")
    receipt = DirectoryObservationModel
    event_id = uuid4()
    evidence_id = uuid4()

    async with migration_engine.begin() as connection:
        await connection.execute(
            insert(receipt).values(
                guild_id="11",
                stream_position=1,
                observation_id=uuid4(),
                event_id=event_id,
                event_type="guild.member.observed",
                command_applied=True,
                evidence_delivery_id=evidence_id,
            )
        )

    await asyncio.to_thread(command.upgrade, config, "0026")

    previous = select(
        receipt.event_id, receipt.evidence_delivery_id, receipt.command_applied
    )

    async with migration_engine.connect() as connection:
        saved = await connection.execute(
            previous.add_columns(receipt.command_delivery_id)
        )
        assert saved.one() == (event_id, evidence_id, True, None)

    with pytest.raises(IntegrityError):
        async with migration_engine.begin() as connection:
            await connection.execute(
                update(receipt).values(
                    command_delivery_id=uuid4(), command_applied=False
                )
            )

    async with migration_engine.begin() as connection:
        await connection.execute(update(receipt).values(command_delivery_id=uuid4()))

    with pytest.raises(CommandError, match="directory observations reference"):
        await asyncio.to_thread(command.downgrade, config, "0025")

    async with migration_engine.begin() as connection:
        await connection.execute(update(receipt).values(command_delivery_id=None))

    await asyncio.to_thread(command.downgrade, config, "0025")

    async with migration_engine.connect() as connection:
        assert (await connection.execute(previous)).one() == (
            event_id,
            evidence_id,
            True,
        )
