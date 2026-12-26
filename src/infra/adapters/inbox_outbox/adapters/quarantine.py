from dataclasses import asdict, dataclass
from datetime import datetime
from typing import override
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import defer

from src.infra.adapters.inbox_outbox.exception.quarantine import (
    InvalidQuarantineTransitionException,
    QuarantineAdmissionException,
    QuarantineConflictException,
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    KafkaRecord,
    ProcessingBarrier,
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

    @override
    async def register(
        self,
        record: KafkaRecord,
        *,
        error_code: str,
        barriers: tuple[ProcessingBarrier, ...],
        next_attempt_at: datetime | None = None,
    ) -> QuarantineEntry:
        QuarantineRegistrationValidator.validate(
            record, error_code, barriers, next_attempt_at
        )

        status = (
            QuarantineStatus.MANUAL
            if next_attempt_at is None
            else QuarantineStatus.WAITING
        )
        statement = (
            insert(KafkaQuarantineModel)
            .values(
                **asdict(record),
                error_code=error_code,
                status=status,
                next_attempt_at=next_attempt_at,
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
            return await self._existing(record)

        await self._session.execute(
            insert(InboxProcessingBarrierModel).values(
                [
                    {
                        "quarantine_id": model.id,
                        "scope": barrier.scope,
                        "scope_key": barrier.guild_id or "",
                        "first_blocked_position": barrier.first_blocked_position,
                    }
                    for barrier in barriers
                ]
            )
        )

        return QuarantineModelConvertor.to_entry(model, record=record)

    async def _existing(self, record: KafkaRecord) -> QuarantineEntry:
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
        model = (await self._session.scalars(statement)).one()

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
        self, entry: QuarantineEntry, *, next_attempt_at: datetime | None
    ) -> None:
        if entry.status is not QuarantineStatus.WAITING:
            raise InvalidQuarantineTransitionException()

        status = (
            QuarantineStatus.MANUAL
            if next_attempt_at is None
            else QuarantineStatus.WAITING
        )

        await self._transition(entry, status, next_attempt_at=next_attempt_at)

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

        await self._verify_admission(event)
        await self._transition(
            entry, QuarantineStatus.ADMITTED, admitted_event_id=event.event_id
        )

    async def _verify_admission(self, event: BaseIntegrationEvent) -> None:
        subscription = InboxSubscription.COMMAND
        message = self._events.to_message(event, subscription=subscription)
        values = InboxMessageModelConvertor.to_values(message)
        required = InboxSubscriptionPolicy.subscriptions(event, subscription)

        matching = select(InboxMessageModel.event_id).filter_by(**values).exists()
        statement = select(InboxDeliveryModel.subscription).where(
            matching,
            InboxDeliveryModel.event_id == event.event_id,
            InboxDeliveryModel.subscription.in_(required),
        )

        if set(await self._session.scalars(statement)) != set(required):
            raise QuarantineAdmissionException()

    async def _transition(
        self,
        entry: QuarantineEntry,
        status: QuarantineStatus,
        *,
        next_attempt_at: datetime | None = None,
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
                next_attempt_at=next_attempt_at,
                admitted_event_id=admitted_event_id,
            )
            .returning(row.id)
        )

        if await self._session.scalar(statement) is None:
            raise StaleQuarantineEntryException()
