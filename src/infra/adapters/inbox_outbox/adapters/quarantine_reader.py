from dataclasses import dataclass
from typing import override

from sqlalchemy import func, select, tuple_
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineTransitionException,
)
from src.infra.adapters.inbox_outbox.ports.quarantine import QuarantineReader
from src.infra.adapters.inbox_outbox.quarantine import (
    QuarantineCandidate,
    QuarantineCursor,
    QuarantineSource,
    QuarantineStatus,
)
from src.infra.db.convertors.quarantine import QuarantineModelConvertor
from src.infra.db.models.quarantine import KafkaQuarantineModel
from src.infra.db.session import ReadSession


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SQLAlchemyQuarantineReader(QuarantineReader):
    _sessions: async_sessionmaker[ReadSession]
    _source: QuarantineSource

    @override
    async def read_next(
        self, *, cursor: QuarantineCursor | None
    ) -> QuarantineCandidate | None:
        row = KafkaQuarantineModel
        statement = (
            select(row, func.now())
            .where(
                row.status == QuarantineStatus.WAITING,
                row.next_attempt_at <= func.now(),
                row.cluster_id == self._source.cluster_id,
                row.consumer_group == self._source.consumer_group,
                tuple_(row.topic, row.topic_id).in_(self._source.topics),
            )
            .order_by(row.next_attempt_at, row.id)
            .limit(1)
        )

        if cursor is not None:
            statement = statement.where(
                row.next_attempt_at <= cursor.through,
                tuple_(row.next_attempt_at, row.id)
                > tuple_(cursor.next_attempt_at, cursor.id),
            )

        async with self._sessions.begin() as session:
            result = (await session.execute(statement)).one_or_none()

            if result is None:
                return None

            model, now = result

            if model.next_attempt_at is None:
                raise InvalidQuarantineTransitionException()

            return QuarantineCandidate(
                entry=QuarantineModelConvertor.to_entry(
                    model,
                    record=QuarantineModelConvertor.to_record(model),
                ),
                cursor=QuarantineCursor(
                    next_attempt_at=model.next_attempt_at,
                    id=model.id,
                    through=cursor.through if cursor is not None else now,
                ),
            )
