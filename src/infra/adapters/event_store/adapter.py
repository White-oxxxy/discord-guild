import logging
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from itertools import batched, groupby
from typing import override
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    Nullable,
    String,
    Uuid,
    column,
    select,
    tuple_,
    update,
    values,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    MemberReconciliationAggregateException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.history import HistoryDomainEvent
from src.domain.event.member import MemberFactRevisionDomainEvent
from src.domain.event.member_reconciliation import MemberReconciliationDomainEvent
from src.domain.event_store.base import (
    EventStore,
    SequenceEntry,
    StreamAppend,
    StreamKey,
    StreamOpenResult,
)
from src.domain.event_store.exception import (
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
from src.infra.adapters.event_store.reassessment import MemberReassessmentQueue
from src.infra.adapters.event_store.reevaluation import MemberReevaluationQueue
from src.infra.adapters.event_store.sequences import EventSequences
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.context import LogContext
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel
from src.infra.db.policies.stream import StreamKeyPolicy
from src.infra.projections.member_audit import MemberAuditProjection
from src.infra.projections.member_open_reconciliation import (
    MemberOpenReconciliationProjection,
)
from src.infra.projections.member_reconciliation import MemberReconciliationProjection
from src.infra.projections.member_role import ActiveMemberRoleProjection

logger = logging.getLogger(__name__)

type ExpectedStream = tuple[UUID, str, str, int]
type VersionGroups = dict[int, list[ExpectedStream]]


@dataclass
class SQLAlchemyEventStoreAdapter(EventStore):
    _session: AsyncSession
    _sequences: EventSequences
    _reassessment_queue: MemberReassessmentQueue
    _reevaluation_queue: MemberReevaluationQueue
    _open_reconciliations: MemberOpenReconciliationProjection
    _streams: AggregateStreamModelConvertor
    _events: DomainEventModelMapper
    _member_audit: MemberAuditProjection
    _member_roles: ActiveMemberRoleProjection
    _member_reconciliation: MemberReconciliationProjection

    @override
    async def find_stream(self, key: StreamKey) -> EntityIdValue | None:
        statement = select(AggregateStreamModel.aggregate_id).where(
            AggregateStreamModel.aggregate_type == key.aggregate_type.value,
            AggregateStreamModel.stream_key == self._streams.encode_key(key),
        )
        aggregate_id = await self._session.scalar(statement)

        return EntityIdValue(aggregate_id) if aggregate_id is not None else None

    @override
    async def open_stream(self, key: StreamKey) -> StreamOpenResult:
        with LogContext(
            operation="event_store.open_stream",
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

                return StreamOpenResult(aggregate_id=existing, created=False)

            logger.debug(
                msg="Event store: created aggregate stream",
                extra={
                    "aggregate_id": aggregate_id,
                    "log_type": LogType.DEV,
                },
            )

            return StreamOpenResult(
                aggregate_id=EntityIdValue(aggregate_id),
                created=True,
            )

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

            events = self._events.from_stream(
                (row for _, _, _, row in rows if row is not None),
                version=version,
                aggregate_type=aggregate_type,
                stream_key=stream_key,
            )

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
    async def load_many(
        self,
        aggregate_ids: list[EntityIdValue],
    ) -> dict[EntityIdValue, list[DomainEvent]]:
        histories: dict[EntityIdValue, list[DomainEvent]] = {}

        for batch in batched(dict.fromkeys(aggregate_ids), 500):
            statement = (
                select(AggregateStreamModel, Nullable(DomainEventModel))
                .outerjoin(DomainEventModel)
                .where(
                    AggregateStreamModel.aggregate_id.in_([key.value for key in batch])
                )
                .order_by(
                    AggregateStreamModel.aggregate_id,
                    DomainEventModel.aggregate_version,
                )
                .execution_options(populate_existing=True)
            )
            rows = await self._session.execute(statement)

            for stream, group in groupby(rows, key=lambda row: row[0]):
                histories[EntityIdValue(stream.aggregate_id)] = (
                    self._events.from_stream(
                        (model for _, model in group if model is not None),
                        version=stream.current_version,
                        aggregate_type=stream.aggregate_type,
                        stream_key=stream.stream_key,
                    )
                )

            if any(key not in histories for key in batch):
                raise StreamNotFoundException()

        return histories

    @override
    async def save(
        self,
        events: list[DomainEvent],
        *,
        expected_version: AggregateVersion,
        observation_id: UUID | None = None,
    ) -> list[SequenceEntry]:
        return await self.save_batch(
            [StreamAppend(events=events, expected_version=expected_version)],
            observation_id=observation_id,
        )

    @override
    async def save_batch(
        self,
        streams: list[StreamAppend],
        *,
        expected_versions: Mapping[StreamKey, AggregateVersion] | None = None,
        observation_id: UUID | None = None,
    ) -> list[SequenceEntry]:
        saved: list[tuple[DomainEvent, DomainEventModel]] = []
        versions: VersionGroups = defaultdict(list)
        seen: set[UUID] = set()

        for stream in streams:
            if not stream.events:
                continue

            first = stream.events[0]
            if (
                not isinstance(first, HistoryDomainEvent)
                or first.aggregate_id.value in seen
            ):
                raise InvalidEventBatchException()

            seen.add(first.aggregate_id.value)
            key = StreamKeyPolicy.for_event(first)
            version = stream.expected_version.value

            for offset, event in enumerate(stream.events, start=1):
                if (
                    not isinstance(event, HistoryDomainEvent)
                    or event.aggregate_id != first.aggregate_id
                    or event.aggregate_version.value != version + offset
                    or StreamKeyPolicy.for_event(event) != key
                ):
                    raise InvalidEventBatchException()

                model = self._events.to_orm(event, observation_id=observation_id)
                saved.append((event, model))

            versions[len(stream.events)].append(
                (
                    first.aggregate_id.value,
                    key.aggregate_type.value,
                    self._streams.encode_key(key),
                    version,
                )
            )

        if not saved:
            if expected_versions:
                await self._guard_versions(expected_versions)

            return []

        await self._validate_appends(streams)

        with LogContext(operation="event_store.save", observation_id=observation_id):
            try:
                if expected_versions:
                    await self._guard_versions(expected_versions)

                await self._advance_batch(versions)

                self._session.add_all(model for _, model in saved)
                await self._session.flush()

                events = [event for event, _ in saved]
                await self._member_roles.apply(events)
                await self._member_reconciliation.apply(events)
                await self._open_reconciliations.apply(events)
                await self._reassessment_queue.enqueue(events)
                await self._reevaluation_queue.enqueue(events)

                for stream in streams:
                    if stream.events:
                        await self._member_audit.apply(stream.events, self)

                entries = await self._sequences.append(saved)

            except IntegrityError as err:
                logger.error(
                    msg="Event store: failed to append domain events",
                    extra={
                        "error_type": type(err).__name__,
                        "event_count": len(saved),
                        "log_type": LogType.DEV,
                    },
                )
                raise EventStoreIntegrityException() from err

            logger.debug(
                msg="Event store: appended domain events",
                extra={
                    "stream_count": len(seen),
                    "event_count": len(saved),
                    "log_type": LogType.DEV,
                },
            )

            return entries

    async def _validate_appends(self, streams: list[StreamAppend]) -> None:
        revised = {
            stream.events[0].aggregate_id: stream
            for stream in streams
            if any(
                isinstance(
                    event,
                    (MemberFactRevisionDomainEvent, MemberReconciliationDomainEvent),
                )
                for event in stream.events
            )
        }

        if not revised:
            return

        histories = await self.load_many(list(revised))

        for identity, stream in revised.items():
            history = histories[identity]

            if len(history) != stream.expected_version.value:
                raise OptimisticLockException()

            combined = [*history, *stream.events]

            try:
                if isinstance(stream.events[0], MemberReconciliationDomainEvent):
                    MemberReconciliationAggregate.rehydrate(combined)
                else:
                    MemberHistoryValidator.validate_references(
                        combined, stored_version=len(history)
                    )
            except (
                InvalidFactRevisionException,
                MemberReconciliationAggregateException,
            ) as error:
                raise InvalidEventBatchException() from error

    async def _guard_versions(
        self,
        expected_versions: Mapping[StreamKey, AggregateVersion],
    ) -> None:
        stream = AggregateStreamModel

        for batch in batched(expected_versions.items(), 500):
            expected = []

            for key, version in batch:
                if version.value == 0:
                    await self.get_or_create_stream(key)

                expected.append(
                    (
                        key.aggregate_type.value,
                        self._streams.encode_key(key),
                        version.value,
                    )
                )

            statement = (
                update(stream)
                .where(
                    tuple_(
                        stream.aggregate_type, stream.stream_key, stream.current_version
                    ).in_(expected)
                )
                .values(
                    current_version=stream.current_version, updated_at=stream.updated_at
                )
                .returning(stream.aggregate_id)
                .execution_options(synchronize_session=False)
            )
            matched = await self._session.scalars(statement)

            if len(matched.all()) != len(batch):
                raise OptimisticLockException()

    async def _advance_batch(self, versions: VersionGroups) -> None:
        if len(versions) == 1:
            await self._advance_grouped(versions)
        else:
            await self._advance_mixed(versions)

    async def _advance_grouped(self, versions: VersionGroups) -> None:
        for increment, expected in versions.items():
            for batch in batched(expected, 500):
                await self._advance_versions(batch, increment)

    async def _advance_mixed(self, versions: VersionGroups) -> None:
        rows = (
            (*row, increment)
            for increment, expected in versions.items()
            for row in expected
        )
        stream = AggregateStreamModel

        for batch in batched(rows, 500):
            changes = values(
                column("id", Uuid),
                column("kind", String),
                column("key", String),
                column("version", BigInteger),
                column("delta", BigInteger),
                name="changes",
            ).data(list(batch))

            statement = (
                update(stream)
                .where(
                    stream.aggregate_id == changes.c.id,
                    stream.aggregate_type == changes.c.kind,
                    stream.stream_key == changes.c.key,
                    stream.current_version == changes.c.version,
                )
                .values(current_version=stream.current_version + changes.c.delta)
                .returning(stream.aggregate_id)
                .execution_options(synchronize_session="fetch")
            )
            updated = set(await self._session.scalars(statement))

            await self._check_versions(tuple(row[:4] for row in batch), updated)

    async def _advance_versions(
        self,
        expected: tuple[ExpectedStream, ...],
        increment: int,
    ) -> None:
        stream = AggregateStreamModel
        statement = (
            update(stream)
            .where(
                tuple_(
                    stream.aggregate_id,
                    stream.aggregate_type,
                    stream.stream_key,
                    stream.current_version,
                ).in_(expected)
            )
            .values(current_version=stream.current_version + increment)
            .returning(stream.aggregate_id)
            .execution_options(synchronize_session="fetch")
        )
        updated = set(await self._session.scalars(statement))

        await self._check_versions(expected, updated)

    async def _check_versions(
        self,
        expected: tuple[ExpectedStream, ...],
        updated: set[UUID],
    ) -> None:
        for identity, _, _, version in expected:
            if identity in updated:
                continue

            current = await self.get_current_agg_version(EntityIdValue(identity))
            if current.value == version:
                raise InvalidEventBatchException()

            logger.debug(
                msg="Event store: aggregate version conflict",
                extra={
                    "aggregate_id": identity,
                    "expected_version": version,
                    "aggregate_version": current.value,
                    "log_type": LogType.DEV,
                },
            )
            raise OptimisticLockException()
