import logging
from dataclasses import asdict, dataclass
from typing import override
from uuid import UUID

from sqlalchemy import delete, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import async_sessionmaker

from src.infra.adapters.inbox_outbox.adapters.barrier import InboxBarrierGuard
from src.infra.adapters.inbox_outbox.exception.review import (
    BarrierResolutionConflictException,
    BarrierReviewAccessUnavailableException,
    BarrierReviewDeniedException,
    StaleBarrierReviewException,
)
from src.infra.adapters.inbox_outbox.ports.review import (
    BarrierResolution,
    BarrierReviewAuthorizer,
)
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope
from src.infra.adapters.inbox_outbox.review.authorization import (
    BarrierReviewAccessPolicy,
)
from src.infra.adapters.inbox_outbox.review.inspector import BarrierInspector
from src.infra.adapters.inbox_outbox.review.types import (
    BarrierResolutionOutcome,
    BarrierReview,
    BarrierReviewGrant,
    ConfirmBarrierReview,
)
from src.infra.adapters.inbox_outbox.review.validator import BarrierReviewValidator
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.models.quarantine import (
    InboxBarrierResolutionModel,
    InboxProcessingBarrierModel,
)
from src.infra.db.session import WriteSession

logger = logging.getLogger(__name__)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SQLAlchemyBarrierResolutionAdapter(BarrierResolution):
    _sessions: async_sessionmaker[WriteSession]
    _inspector: BarrierInspector
    _authorizer: BarrierReviewAuthorizer
    _retry: TransactionRetry

    @override
    async def confirm(self, request: ConfirmBarrierReview) -> BarrierResolutionOutcome:
        BarrierReviewValidator.validate(request)
        principal: UUID | None = None

        async def attempt() -> BarrierResolutionOutcome:
            nonlocal principal
            grant = await self._authorize(request)

            if principal is not None and principal != grant.operator_id:
                raise BarrierReviewDeniedException()

            principal = grant.operator_id

            async with self._sessions() as session, session.begin():
                await session.connection(
                    execution_options={"isolation_level": "SERIALIZABLE"}
                )
                outcome = await self._record(session, grant)
                BarrierReviewAccessPolicy.require_active(grant)

            return outcome

        try:
            return await self._retry.run(attempt)
        except (
            BarrierReviewDeniedException,
            BarrierReviewAccessUnavailableException,
        ) as error:
            logger.warning(
                "Inbox barrier authorization failed",
                extra={
                    "log_type": LogType.DEV,
                    "operation": "confirm_barrier_review",
                    "request_id": request.request_id,
                    "quarantine_id": request.expected.quarantine_id,
                    "error_type": type(error).__name__,
                },
            )
            raise

    async def _authorize(self, request: ConfirmBarrierReview) -> BarrierReviewGrant:
        try:
            access = await self._authorizer.authorize(request)
        except OSError:
            raise BarrierReviewAccessUnavailableException() from None

        return BarrierReviewAccessPolicy.require_grant(access, request)

    async def _record(
        self, session: WriteSession, grant: BarrierReviewGrant
    ) -> BarrierResolutionOutcome:
        request = grant.confirmation
        expected = request.expected
        decision = {
            **asdict(expected),
            "request_id": request.request_id,
            "case_id": request.case_id,
            "operator_id": grant.operator_id,
        }

        if await self._recorded(session, decision):
            return BarrierResolutionOutcome.ALREADY_RELEASED

        guard = InboxBarrierGuard(_session=session)
        revision = None

        if expected.scope is BarrierScope.GUILD and expected.guild_id is not None:
            revision = await guard.acquire_existing(expected.guild_id)

            if revision is None:
                raise StaleBarrierReviewException()

        current = await self._inspector.inspect(session, expected.barrier_id)

        if current != expected:
            raise StaleBarrierReviewException()

        audit = (
            insert(InboxBarrierResolutionModel)
            .values(**decision)
            .on_conflict_do_nothing()
            .returning(InboxBarrierResolutionModel.request_id)
        )

        if await session.scalar(audit) is None:
            if await self._recorded(session, decision):
                return BarrierResolutionOutcome.ALREADY_RELEASED

            raise BarrierResolutionConflictException()

        await self._release(session, expected)

        if revision is not None and expected.guild_id is not None:
            await guard.advance(expected.guild_id, revision)

        return BarrierResolutionOutcome.RELEASED

    @staticmethod
    async def _recorded(session: WriteSession, decision: dict[str, object]) -> bool:
        audit = InboxBarrierResolutionModel
        lookup = select(audit.__table__).where(
            or_(
                audit.request_id == decision["request_id"],
                audit.barrier_id == decision["barrier_id"],
            )
        )
        records = (await session.execute(lookup)).mappings().all()

        if not records:
            return False

        if len(records) != 1 or any(
            records[0][key] != value for key, value in decision.items()
        ):
            raise BarrierResolutionConflictException()

        return True

    @staticmethod
    async def _release(session: WriteSession, expected: BarrierReview) -> None:
        barrier = InboxProcessingBarrierModel
        removal = (
            delete(barrier)
            .where(
                barrier.id == expected.barrier_id,
                barrier.quarantine_id == expected.quarantine_id,
                barrier.scope == expected.scope,
                barrier.awaiting_route == (expected.scope is BarrierScope.PARTITION),
                barrier.command_delivery_id.is_(None),
            )
            .returning(barrier.id)
            .execution_options(synchronize_session=False)
        )

        if await session.scalar(removal) is None:
            raise StaleBarrierReviewException()
