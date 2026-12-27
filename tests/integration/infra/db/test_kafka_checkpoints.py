import asyncio
from dataclasses import asdict

import pytest
from alembic import command
from alembic.config import Config
from alembic.util.exc import CommandError
from sqlalchemy import insert, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine

from src.infra.adapters.inbox_outbox.convertors.checkpoint import (
    KafkaCheckpointConvertor,
)
from src.infra.db.models.checkpoint import KafkaCheckpointModel
from src.infra.db.models.quarantine import KafkaQuarantineModel
from tests.factories.quarantine_record import kafka_record, rejected_record


async def test_upgrade_does_not_infer_progress_from_quarantine(
    migration_engine: AsyncEngine,
) -> None:
    config = Config("alembic.ini")
    await asyncio.to_thread(command.upgrade, config, "0028")

    async with migration_engine.begin() as connection:
        await connection.execute(rejected_record())

    await asyncio.to_thread(command.upgrade, config, "0029")
    source = KafkaCheckpointConvertor.to_partition(kafka_record())
    row = KafkaCheckpointModel

    async with migration_engine.begin() as connection:
        assert await connection.scalar(select(row.next_offset)) is None
        assert await connection.scalar(select(KafkaQuarantineModel.offset)) == 0

        await connection.execute(
            insert(row).values(**asdict(source), next_offset=2**40, ownership_epoch=3)
        )

    with pytest.raises(CommandError, match="nonempty Kafka checkpoints"):
        await asyncio.to_thread(command.downgrade, config, "0028")

    async with migration_engine.connect() as connection:
        assert await connection.scalar(select(row.next_offset)) == 2**40


@pytest.mark.usefixtures("queue_request")
@pytest.mark.parametrize(
    "fields",
    [
        {"cluster_id": " "},
        {"topic_id": ""},
        {"topic": ""},
        {"consumer_group": ""},
        {"partition": -1},
        {"partition": 2**31},
        {"next_offset": -1},
        {"ownership_epoch": -1},
    ],
)
async def test_checkpoint_constraints(
    migration_engine: AsyncEngine, fields: dict[str, object]
) -> None:
    source = KafkaCheckpointConvertor.to_partition(kafka_record())
    values = {**asdict(source), "next_offset": 0, "ownership_epoch": 0, **fields}

    async with migration_engine.connect() as connection:
        with pytest.raises(IntegrityError, match="CHECK constraint"):
            await connection.execute(insert(KafkaCheckpointModel).values(values))
