import logging
from dataclasses import dataclass
from typing import override
from uuid import UUID

from sqlalchemy import Nullable, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.event.base import DomainEvent
from src.domain.event.history import HistoryDomainEvent
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import (
    CorruptedStreamException,
    InvalidEventBatchException,
    OptimisticLockException,
    StreamNotFoundException,
)
from src.domain.uuid7 import uuid7_native
from src.domain.validators.member import MemberHistoryValidator
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.entity import EntityIdValue
from src.infra.adapters.event_store.exception import EventStoreIntegrityException
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.policies.stream import StreamKeyPolicy
from src.infra.projections.member_audit import MemberAuditProjection
from src.infra.projections.member_role import ActiveMemberRoleProjection

logger = logging.getLogger(__name__)


@dataclass
class SQLAlchemyEventStoreAdapter(EventStore):
    _session: AsyncSession
    _streams: AggregateStreamModelConvertor
    _events: DomainEventModelMapper
    _member_audit: MemberAuditProjection
    _member_roles: ActiveMemberRoleProjection

    @override
    async def find_stream(self, key: StreamKey) -> EntityIdValue | None:
        statement = select(AggregateStreamModel.aggregate_id).where(
            AggregateStreamModel.aggregate_type == key.aggregate_type.value,
            AggregateStreamModel.stream_key == self._streams.encode_key(key),
        )
        aggregate_id = await self._session.scalar(statement)

        return EntityIdValue(aggregate_id) if aggregate_id is not None else None

    @override
    async def get_or_create_stream(self, key: StreamKey) -> EntityIdValue:
        with LogContext(
            operation="event_store.get_or_create_stream",
            aggregate_type=key.aggregate_type.value,
            guild_id=key.guild_id,
        ):
            statement = (
                insert(AggregateStreamModel)
                .values(
                    aggregate_id=uuid7_native(),
                    aggregate_type=key.aggregate_type.value,
                    stream_key=self._streams.encode_key(key),
                    current_version=0,
                )
                .on_conflict_do_nothing(
                    index_elements=[
                        AggregateStreamModel.aggregate_type,
                        AggregateStreamModel.stream_key,
                    ],
                )
                .returning(AggregateStreamModel.aggregate_id)
            )
            aggregate_id = await self._session.scalar(statement)

            if aggregate_id is None:
                existing = await self.find_stream(key)

                if existing is None:
                    raise OptimisticLockException()

                return existing

            logger.debug(
                msg="Event store: created aggregate stream",
                extra={
                    "aggregate_id": aggregate_id,
                    "log_type": LogType.DEV,
                },
            )

            return EntityIdValue(aggregate_id)

    @override
    async def has_observation(
        self,
        aggregate_id: EntityIdValue,
        observation_id: UUID,
    ) -> bool:
        statement = select(
            select(DomainEventModel.event_id)
            .where(
                DomainEventModel.aggregate_id == aggregate_id.value,
                DomainEventModel.observation_id == observation_id,
            )
            .exists()
        )

        return bool(await self._session.scalar(statement))

    @override
    async def get_current_agg_version(
        self,
        aggregate_id: EntityIdValue,
    ) -> AggregateVersion:
        statement = select(AggregateStreamModel.current_version).where(
            AggregateStreamModel.aggregate_id == aggregate_id.value,
        )
        version = await self._session.scalar(statement)

        if version is None:
            raise StreamNotFoundException()

        return AggregateVersion(version)

    @override
    async def load(
        self,
        aggregate_id: EntityIdValue,
        *,
        through_version: AggregateVersion | None = None,
    ) -> list[DomainEvent]:
        with LogContext(
            operation="event_store.load",
            aggregate_id=aggregate_id.value,
        ):
            join_condition = (
                DomainEventModel.aggregate_id == AggregateStreamModel.aggregate_id
            )
            if through_version is not None:
                join_condition &= (
                    DomainEventModel.aggregate_version <= through_version.value
                )

            statement = (
                select(
                    AggregateStreamModel.current_version,
                    AggregateStreamModel.aggregate_type,
                    AggregateStreamModel.stream_key,
                    Nullable(DomainEventModel),
                )
                .outerjoin(DomainEventModel, join_condition)
                .where(AggregateStreamModel.aggregate_id == aggregate_id.value)
                .order_by(DomainEventModel.aggregate_version)
            )
            rows = (await self._session.execute(statement)).all()

            if not rows:
                raise StreamNotFoundException()

            version, aggregate_type, stream_key, _ = rows[0]

            if through_version is not None:
                version = min(version, through_version.value)

            events: list[DomainEvent] = []

            for _, _, _, row in rows:
                if row is None:
                    continue

                if row.aggregate_version != len(events) + 1:
                    raise CorruptedStreamException()

                event = self._events.from_orm(row)

                if not isinstance(event, HistoryDomainEvent):
                    raise CorruptedStreamException()

                key = StreamKeyPolicy.for_event(event)

                if (
                    key.aggregate_type != aggregate_type
                    or self._streams.encode_key(key) != stream_key
                ):
                    raise CorruptedStreamException()

                events.append(event)

            if len(events) != version:
                raise CorruptedStreamException()

            if aggregate_type == AggregateType.GUILD_MEMBER:
                try:
                    MemberHistoryValidator.validate_references(events)

                except InvalidFactRevisionException as err:
                    raise CorruptedStreamException() from err

            logger.debug(
                msg="Event store: loaded aggregate history",
                extra={
                    "aggregate_version": version,
                    "aggregate_type": aggregate_type,
                    "log_type": LogType.DEV,
                },
            )

            return events

    @override
    async def save(
        self,
        events: list[DomainEvent],
        *,
        expected_version: AggregateVersion,
        observation_id: UUID | None = None,
    ) -> None:
        if not events:
            return

        first = events[0]

        if not isinstance(first, HistoryDomainEvent):
            raise InvalidEventBatchException()

        key = StreamKeyPolicy.for_event(first)
        aggregate_id = first.aggregate_id.value
        version = expected_version.value

        with LogContext(
            operation="event_store.save",
            aggregate_id=aggregate_id,
            aggregate_type=key.aggregate_type.value,
            observation_id=observation_id,
        ):
            models: list[DomainEventModel] = []

            for offset, event in enumerate(events, start=1):
                if (
                    not isinstance(event, HistoryDomainEvent)
                    or event.aggregate_id != first.aggregate_id
                    or event.aggregate_version.value != version + offset
                    or StreamKeyPolicy.for_event(event) != key
                ):
                    raise InvalidEventBatchException()

                models.append(self._events.to_orm(event, observation_id=observation_id))

            statement = (
                update(AggregateStreamModel)
                .where(
                    AggregateStreamModel.aggregate_id == aggregate_id,
                    AggregateStreamModel.aggregate_type == key.aggregate_type.value,
                    AggregateStreamModel.stream_key == self._streams.encode_key(key),
                    AggregateStreamModel.current_version == version,
                )
                .values(current_version=version + len(models))
                .returning(AggregateStreamModel.current_version)
            )
            new_version = await self._session.scalar(statement)

            if new_version is None:
                current = await self.get_current_agg_version(first.aggregate_id)

                if current == expected_version:
                    raise InvalidEventBatchException()

                logger.debug(
                    msg="Event store: aggregate version conflict",
                    extra={
                        "expected_version": version,
                        "aggregate_version": current.value,
                        "log_type": LogType.DEV,
                    },
                )

                raise OptimisticLockException()

            try:
                self._session.add_all(models)
                await self._session.flush()

                if key.aggregate_type is AggregateType.GUILD_MEMBER:
                    await self._member_roles.apply(events)

                await self._member_audit.apply(events, self)

            except IntegrityError as err:
                logger.error(
                    msg="Event store: failed to append domain events",
                    extra={
                        "error_type": type(err).__name__,
                        "event_count": len(models),
                        "log_type": LogType.DEV,
                    },
                )

                raise EventStoreIntegrityException() from err

            logger.debug(
                msg="Event store: appended domain events",
                extra={
                    "aggregate_version": new_version,
                    "event_count": len(models),
                    "log_type": LogType.DEV,
                },
            )
