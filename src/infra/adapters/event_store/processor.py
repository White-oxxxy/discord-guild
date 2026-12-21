import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import ClassVar, override
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

from src.application.command.member.reassess_member_reconciliation.command import (
    ReassessMemberReconciliationCommand,
)
from src.application.command.member.reassess_member_reconciliation.handler import (
    ReassessMemberReconciliationCommandHandler,
)
from src.application.command.member.reevaluate_member_reconciliation.command import (
    ReevaluateMemberReconciliationCommand,
)
from src.application.command.member.reevaluate_member_reconciliation.handler import (
    ReevaluateMemberReconciliationCommandHandler,
)
from src.application.command.member.review.exception import (
    ManualMemberReviewRequiredException,
)
from src.application.ports.transactional_manager import TransactionalManager
from src.domain.event.base import DomainEvent
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
)
from src.domain.event_store.exception import (
    CorruptedStreamException,
    OptimisticLockException,
)
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.models.member_reassessment import (
    MemberReassessmentJobModel,
    MemberReevaluationJobModel,
    ReassessmentJobStatus,
)

logger = logging.getLogger(__name__)

type ReviewJob = MemberReassessmentJobModel | MemberReevaluationJobModel
type SelectedJob = tuple[UUID, UUID, int]

MAX_ATTEMPTS = 5
MAX_CONFLICT_ATTEMPTS = 3


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberReviewProcessor(ABC):
    _model: ClassVar[type[ReviewJob]]
    _source: ClassVar[InstrumentedAttribute[UUID]]

    _session: AsyncSession
    _transactional_manager: TransactionalManager
    _events: DomainEventModelMapper
    _retry: TransactionRetry

    async def process_next(self) -> ReassessmentJobStatus | None:
        selected: SelectedJob | None = None

        async def execute() -> ReassessmentJobStatus | None:
            nonlocal selected
            async with self._transactional_manager.transaction():
                claimed = await self._claim(selected)

                if claimed is None:
                    return None

                job, source = claimed
                selected = (source, job.trigger_event_id, job.attempts)
                event = await self._load_event(source)

                try:
                    await self._handle(event, job.trigger_event_id)

                except ManualMemberReviewRequiredException as error:
                    job.status = ReassessmentJobStatus.MANUAL
                    job.last_error_code = type(error).__name__

                else:
                    job.status = ReassessmentJobStatus.COMPLETED
                    job.last_error_code = None

                job.attempts += 1
                return job.status

        try:
            for attempt in range(1, MAX_CONFLICT_ATTEMPTS):
                try:
                    return await self._retry.run(execute)

                except OptimisticLockException:
                    logger.warning(
                        "Retrying member review",
                        extra={"processor": type(self).__name__, "attempt": attempt},
                    )

            return await self._retry.run(execute)

        except Exception as error:
            if selected is None:
                raise

            identity, trigger, attempts = selected
            logger.exception(
                "Member review failed",
                extra={
                    "processor": type(self).__name__,
                    "source_event_id": identity,
                    "trigger_event_id": trigger,
                    "attempt": attempts + 1,
                },
            )
            code = type(error).__name__
            return await self._retry.run(
                lambda: self._record_failure(identity, trigger, attempts, code)
            )

    async def _claim(
        self, selected: SelectedJob | None
    ) -> tuple[ReviewJob, UUID] | None:
        job = self._model
        source = type(self)._source
        statement = (
            select(job, source)
            .where(
                job.status == ReassessmentJobStatus.PENDING,
                job.next_attempt_at <= func.now(),
            )
            .order_by(job.next_attempt_at, source, job.trigger_event_id)
            .limit(1)
            .execution_options(populate_existing=True)
        )

        if selected is not None:
            identity, trigger, attempts = selected
            statement = statement.where(
                source == identity,
                job.trigger_event_id == trigger,
                job.attempts == attempts,
            )

        rows = await self._session.execute(
            statement.with_for_update(skip_locked=selected is None)
        )

        row = rows.one_or_none()

        if row is None:
            return None

        claimed, identity = row

        return claimed, identity

    async def _load_event(self, identity: UUID) -> DomainEvent:
        row = await self._session.scalar(
            select(DomainEventModel).where(DomainEventModel.event_id == identity)
        )

        if row is None:
            raise CorruptedStreamException()

        return self._events.from_orm(row)

    @abstractmethod
    async def _handle(self, event: DomainEvent, trigger: UUID) -> None: ...

    async def _record_failure(
        self, identity: UUID, trigger: UUID, attempts: int, code: str
    ) -> ReassessmentJobStatus | None:
        job = self._model
        source = type(self)._source
        status = (
            ReassessmentJobStatus.FAILED
            if attempts + 1 >= MAX_ATTEMPTS
            else ReassessmentJobStatus.PENDING
        )
        statement = (
            update(job)
            .where(
                source == identity,
                job.trigger_event_id == trigger,
                job.status == ReassessmentJobStatus.PENDING,
                job.attempts == attempts,
            )
            .values(
                status=status,
                attempts=attempts + 1,
                last_error_code=code,
                next_attempt_at=func.now()
                + timedelta(seconds=2 ** min(attempts, MAX_ATTEMPTS)),
            )
            .returning(job.status)
            .execution_options(synchronize_session=False)
        )

        async with self._transactional_manager.transaction():
            return await self._session.scalar(statement)


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberReassessmentProcessor(MemberReviewProcessor):
    _model = MemberReassessmentJobModel
    _source = MemberReassessmentJobModel.result_event_id

    _handler: ReassessMemberReconciliationCommandHandler

    @override
    async def _handle(self, event: DomainEvent, trigger: UUID) -> None:
        if not isinstance(event, MemberReconciliationAcceptedDomainEvent):
            raise CorruptedStreamException()

        command = ReassessMemberReconciliationCommand(
            guild_id=event.key.guild_id.value,
            user_id=event.key.user_id.value,
            decision_id=event.decision_id,
            result_event_id=event.id,
            trigger_event_id=trigger,
            decided_at=max(datetime.now(UTC), event.decided_at),
        )
        await self._handler.handle(command)


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberReevaluationProcessor(MemberReviewProcessor):
    _model = MemberReevaluationJobModel
    _source = MemberReevaluationJobModel.opening_event_id

    _handler: ReevaluateMemberReconciliationCommandHandler

    @override
    async def _handle(self, event: DomainEvent, trigger: UUID) -> None:
        if not isinstance(event, MemberReassessmentOpenedDomainEvent):
            raise CorruptedStreamException()

        command = ReevaluateMemberReconciliationCommand(
            guild_id=event.key.guild_id.value,
            user_id=event.key.user_id.value,
            decision_id=event.decision_id,
            decided_at=max(datetime.now(UTC), event.created_at),
        )
        await self._handler.handle(command)
