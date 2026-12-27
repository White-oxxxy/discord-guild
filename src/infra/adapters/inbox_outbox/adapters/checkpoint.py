from dataclasses import asdict, dataclass
from typing import override

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert

from src.infra.adapters.inbox_outbox.checkpoint import KafkaCheckpoint, KafkaPartition
from src.infra.adapters.inbox_outbox.exception.checkpoint import (
    InvalidKafkaCheckpointException,
    StaleKafkaCheckpointException,
)
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.inbox_outbox.validators.checkpoint import (
    KafkaCheckpointValidator,
)
from src.infra.db.models.checkpoint import KafkaCheckpointModel
from src.infra.db.session import WriteSession


@dataclass(
    slots=True,
    kw_only=True,
)
class SQLAlchemyKafkaCheckpointAdapter(KafkaCheckpointStore):
    _session: WriteSession

    @override
    async def read(self, source: KafkaPartition) -> KafkaCheckpoint | None:
        KafkaCheckpointValidator.source(source)
        row = KafkaCheckpointModel
        statement = select(row.topic, row.next_offset, row.ownership_epoch).where(
            row.cluster_id == source.cluster_id,
            row.topic_id == source.topic_id,
            row.consumer_group == source.consumer_group,
            row.partition == source.partition,
        )
        current = (await self._session.execute(statement)).one_or_none()

        if current is None:
            return None

        if current.topic != source.topic:
            raise InvalidKafkaCheckpointException()

        return KafkaCheckpoint(
            source=source,
            next_offset=current.next_offset,
            ownership_epoch=current.ownership_epoch,
        )

    @override
    async def initialize(self, source: KafkaPartition) -> KafkaCheckpoint:
        KafkaCheckpointValidator.source(source)
        row = KafkaCheckpointModel
        statement = (
            insert(row)
            .values(**asdict(source), next_offset=0, ownership_epoch=0)
            .on_conflict_do_nothing()
            .returning(row.next_offset)
        )

        if await self._session.scalar(statement) is None:
            raise StaleKafkaCheckpointException()

        return KafkaCheckpoint(source=source, next_offset=0, ownership_epoch=0)

    @override
    async def acquire(self, expected: KafkaCheckpoint) -> KafkaCheckpoint:
        KafkaCheckpointValidator.validate(expected)

        if expected.ownership_epoch == 2**63 - 1:
            raise InvalidKafkaCheckpointException()

        row = KafkaCheckpointModel
        statement = (
            update(row)
            .filter_by(**asdict(expected.source))
            .where(
                row.ownership_epoch == expected.ownership_epoch,
                row.next_offset >= expected.next_offset,
            )
            .values(ownership_epoch=row.ownership_epoch + 1)
            .returning(row.next_offset, row.ownership_epoch)
        )
        current = (await self._session.execute(statement)).one_or_none()

        if current is None:
            raise StaleKafkaCheckpointException()

        return KafkaCheckpoint(
            source=expected.source,
            next_offset=current.next_offset,
            ownership_epoch=current.ownership_epoch,
        )

    @override
    async def advance(
        self, expected: KafkaCheckpoint, *, offset: int
    ) -> KafkaCheckpoint:
        KafkaCheckpointValidator.advance(expected, offset)

        row = KafkaCheckpointModel
        statement = (
            update(row)
            .filter_by(**asdict(expected.source))
            .where(
                row.ownership_epoch == expected.ownership_epoch,
                row.next_offset == expected.next_offset,
            )
            .values(next_offset=offset + 1)
            .returning(row.next_offset)
        )
        position = await self._session.scalar(statement)

        if position is None:
            raise StaleKafkaCheckpointException()

        return KafkaCheckpoint(
            source=expected.source,
            next_offset=position,
            ownership_epoch=expected.ownership_epoch,
        )
