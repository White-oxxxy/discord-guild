from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import override
from uuid import UUID

from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import defer

from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.inbox_outbox.adapters.barrier import InboxBarrierGuard
from src.infra.adapters.inbox_outbox.adapters.barrier_release import GuildBarrierRelease
from src.infra.adapters.inbox_outbox.adapters.directory_proof import (
    DirectoryCommandProof,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineTransitionException,
    QuarantineAdmissionException,
    QuarantineConflictException,
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierReleaseOutcome,
    BarrierScope,
    KafkaRecord,
    ProcessingBarrier,
    QuarantineDecision,
    QuarantineEntry,
    QuarantineStatus,
)
from src.infra.adapters.inbox_outbox.subscriptions import InboxSubscriptionPolicy
from src.infra.adapters.inbox_outbox.validators.quarantine import (
    QuarantineRegistrationValidator,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    DirectoryObservation,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.convertors.quarantine import QuarantineModelConvertor
from src.infra.db.models.inbox import InboxDeliveryModel, InboxMessageModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from src.infra.db.session import WriteSession


@dataclass
class SQLAlchemyQuarantineAdapter(Quarantine):
    _session: WriteSession
    _events: InboxEventMapper
    _history: DomainEventModelMapper

    def _guild_barriers(self) -> GuildBarrierRelease:
        return GuildBarrierRelease(
            _session=self._session,
            _events=self._events,
            _proof=DirectoryCommandProof(
                _session=self._session, _history=self._history
            ),
        )

    @override
    async def register(
        self,
        record: KafkaRecord,
        *,
        error_code: str,
        barriers: tuple[ProcessingBarrier, ...],
        next_attempt_at: datetime | None = None,
        retry_after: timedelta | None = None,
    ) -> QuarantineEntry:
        QuarantineRegistrationValidator.validate(
            record, error_code, barriers, next_attempt_at, retry_after
        )

        status = (
            QuarantineStatus.MANUAL
            if next_attempt_at is None and retry_after is None
            else QuarantineStatus.WAITING
        )
        statement = (
            insert(KafkaQuarantineModel)
            .values(
                **asdict(record),
                error_code=error_code,
                status=status,
                next_attempt_at=(
                    func.now() + retry_after
                    if retry_after is not None
                    else next_attempt_at
                ),
            )
            .on_conflict_do_nothing(
                index_elements=[
                    "cluster_id",
                    "topic_id",
                    "consumer_group",
                    "partition",
                    "offset",
                ]
            )
            .returning(KafkaQuarantineModel)
            .options(
                defer(KafkaQuarantineModel.key),
                defer(KafkaQuarantineModel.headers),
                defer(KafkaQuarantineModel.payload),
            )
        )
        model = await self._session.scalar(statement)

        if model is None:
            existing = await self.find(record)

            if existing is None:
                raise StaleQuarantineEntryException()

            return existing

        guard = InboxBarrierGuard(_session=self._session)
        guilds = sorted(
            barrier.guild_id for barrier in barriers if barrier.guild_id is not None
        )
        revisions = {guild: await guard.acquire(guild) for guild in guilds}

        await self._session.execute(
            insert(InboxProcessingBarrierModel).values(
                [
                    {
                        "quarantine_id": model.id,
                        "scope": barrier.scope,
                        "scope_key": barrier.guild_id or "",
                        "first_blocked_position": barrier.first_blocked_position,
                        "awaiting_route": barrier.awaiting_route,
                    }
                    for barrier in barriers
                ]
            )
        )

        for guild, revision in revisions.items():
            await guard.advance(guild, revision)

        return QuarantineModelConvertor.to_entry(model, record=record)

    @override
    async def find(self, record: KafkaRecord) -> QuarantineEntry | None:
        statement = (
            select(KafkaQuarantineModel)
            .where(
                KafkaQuarantineModel.cluster_id == record.cluster_id,
                KafkaQuarantineModel.topic_id == record.topic_id,
                KafkaQuarantineModel.consumer_group == record.consumer_group,
                KafkaQuarantineModel.partition == record.partition,
                KafkaQuarantineModel.offset == record.offset,
            )
            .execution_options(populate_existing=True)
        )
        model = (await self._session.scalars(statement)).one_or_none()

        if model is None:
            return None

        if QuarantineModelConvertor.to_record(model) != record:
            raise QuarantineConflictException()

        return QuarantineModelConvertor.to_entry(model, record=record)

    @override
    async def get(self, identity: UUID) -> QuarantineEntry | None:
        model = await self._session.get(
            KafkaQuarantineModel, identity, populate_existing=True
        )
        if model is None:
            return None

        return QuarantineModelConvertor.to_entry(
            model, record=QuarantineModelConvertor.to_record(model)
        )

    @override
    async def retry_failed(
        self,
        entry: QuarantineEntry,
        *,
        next_attempt_at: datetime | None = None,
        retry_after: timedelta | None = None,
    ) -> None:
        if entry.status is not QuarantineStatus.WAITING:
            raise InvalidQuarantineTransitionException()

        if retry_after is not None and (
            next_attempt_at is not None or retry_after <= timedelta()
        ):
            raise InvalidQuarantineTransitionException()

        status = (
            QuarantineStatus.MANUAL
            if next_attempt_at is None and retry_after is None
            else QuarantineStatus.WAITING
        )

        await self._transition(
            entry, status, next_attempt_at=next_attempt_at, retry_after=retry_after
        )

    @override
    async def resume(
        self, entry: QuarantineEntry, *, next_attempt_at: datetime
    ) -> None:
        if entry.status is not QuarantineStatus.MANUAL:
            raise InvalidQuarantineTransitionException()

        await self._transition(
            entry, QuarantineStatus.WAITING, next_attempt_at=next_attempt_at
        )

    @override
    async def admit(
        self, entry: QuarantineEntry, *, event: BaseIntegrationEvent
    ) -> None:
        if entry.status not in (QuarantineStatus.WAITING, QuarantineStatus.MANUAL):
            raise InvalidQuarantineTransitionException()

        command_id = await self._verify_admission(event)
        await self._transition(
            entry, QuarantineStatus.ADMITTED, admitted_event_id=event.event_id
        )

        if isinstance(event, DirectoryObservation):
            release = self._guild_barriers()
            await release.resolve_route(entry.id, event)

            if command_id is not None:
                await release.bind(entry.id, event, command_id)

    @override
    async def confirm_admission(
        self,
        record: KafkaRecord,
        *,
        expected: QuarantineEntry | None,
        event: BaseIntegrationEvent,
    ) -> None:
        if await self.find(record) != expected:
            raise StaleQuarantineEntryException()

        if expected is not None and (
            expected.status is not QuarantineStatus.ADMITTED
            or expected.admitted_event_id != event.event_id
        ):
            raise QuarantineAdmissionException()

        await self._verify_admission(event)

    @override
    async def release_coverage(
        self, event: CollectionCoverageChangedIntegrationEvent
    ) -> None:
        barrier = InboxProcessingBarrierModel
        refusal = KafkaQuarantineModel
        delivery = InboxDeliveryModel
        message = self._events.to_message(event, subscription=InboxSubscription.COMMAND)
        values = InboxMessageModelConvertor.to_values(message)

        admitted = (
            select(refusal.id)
            .where(
                refusal.id == barrier.quarantine_id,
                refusal.status == QuarantineStatus.ADMITTED,
                refusal.admitted_event_id == event.event_id,
            )
            .correlate(barrier)
        )
        processing = select(delivery.id).where(
            delivery.event_id == event.event_id,
            delivery.subscription == InboxSubscription.COMMAND,
            delivery.status == MessageStatus.PROCESSING,
        )
        matching = select(InboxMessageModel.event_id).filter_by(**values)

        await self._session.execute(
            delete(barrier)
            .where(
                barrier.scope == BarrierScope.PARTITION,
                barrier.awaiting_route,
                admitted.exists(),
                processing.exists(),
                matching.exists(),
            )
            .execution_options(synchronize_session=False)
        )

    @override
    async def release_applied(
        self,
        entry: QuarantineDecision,
        *,
        guild_id: str,
        expected_command_id: UUID | None = None,
    ) -> BarrierReleaseOutcome:
        release = self._guild_barriers()
        return await release.release(
            entry, guild_id=guild_id, expected_command_id=expected_command_id
        )

    async def _verify_admission(self, event: BaseIntegrationEvent) -> UUID | None:
        subscription = InboxSubscription.COMMAND
        message = self._events.to_message(event, subscription=subscription)
        values = InboxMessageModelConvertor.to_values(message)
        required = InboxSubscriptionPolicy.subscriptions(event, subscription)

        matching = select(InboxMessageModel.event_id).filter_by(**values).exists()
        row = InboxDeliveryModel
        statement = select(row.subscription, row.id, row.status).where(
            matching,
            row.event_id == event.event_id,
            row.subscription.in_(required),
        )
        deliveries = (await self._session.execute(statement)).all()

        if {item.subscription for item in deliveries} != set(required):
            raise QuarantineAdmissionException()

        if any(item.status != MessageStatus.PENDING for item in deliveries):
            return None

        return next(item.id for item in deliveries if item.subscription == subscription)

    async def _transition(
        self,
        entry: QuarantineEntry,
        status: QuarantineStatus,
        *,
        next_attempt_at: datetime | None = None,
        retry_after: timedelta | None = None,
        admitted_event_id: UUID | None = None,
    ) -> None:
        if next_attempt_at is not None and next_attempt_at.utcoffset() is None:
            raise InvalidQuarantineTransitionException()

        row = KafkaQuarantineModel
        resumed = (
            entry.status is QuarantineStatus.MANUAL
            and status is QuarantineStatus.WAITING
        )
        statement = (
            update(row)
            .where(
                row.id == entry.id,
                row.version == entry.version,
                row.status == entry.status,
            )
            .values(
                status=status,
                version=row.version + 1,
                attempts=row.attempts if resumed else row.attempts + 1,
                next_attempt_at=(
                    func.now() + retry_after
                    if retry_after is not None
                    else next_attempt_at
                ),
                admitted_event_id=admitted_event_id,
            )
            .returning(row.id)
        )

        if await self._session.scalar(statement) is None:
            raise StaleQuarantineEntryException()
