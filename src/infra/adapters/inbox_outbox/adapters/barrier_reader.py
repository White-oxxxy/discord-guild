from dataclasses import dataclass
from typing import override

from sqlalchemy import Subquery, Uuid, and_, cast, or_, select
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.orm import aliased

from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.inbox_outbox.ports.quarantine import BarrierPageReader
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierCandidate,
    BarrierCursor,
    BarrierPage,
    BarrierScope,
    CoverageBarrierCandidate,
    GuildBarrierCandidate,
    QuarantineDecision,
    QuarantineStatus,
)
from src.infra.db.models.directory import (
    DirectoryObservationModel,
    DirectoryProgressModel,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from src.infra.db.models.quarantine import (
    InboxProcessingBarrierModel,
    KafkaQuarantineModel,
)
from src.infra.db.session import ReadSession


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SQLAlchemyBarrierPageReader(BarrierPageReader):
    _sessions: async_sessionmaker[ReadSession]

    @staticmethod
    def _window(cursor: BarrierCursor | None, size: int) -> Subquery:
        barrier = InboxProcessingBarrierModel
        window = (
            select(
                barrier.id,
                barrier.scope,
                barrier.scope_key,
                barrier.awaiting_route,
                barrier.quarantine_id,
                barrier.command_delivery_id,
                barrier.first_blocked_position,
            )
            .order_by(barrier.id)
            .limit(size)
        )

        if cursor is None:
            through = (
                select(barrier.id)
                .correlate(None)
                .order_by(barrier.id.desc())
                .limit(1)
                .scalar_subquery()
            )
        else:
            through = cast(cursor.through, Uuid)
            window = window.where(
                barrier.id > cursor.after,
                barrier.id <= cursor.through,
            )

        return window.add_columns(through.label("through")).subquery()

    @override
    async def read_page(
        self, *, cursor: BarrierCursor | None, size: int
    ) -> BarrierPage:
        page = self._window(cursor, size)
        command = InboxDeliveryModel
        evidence = aliased(InboxDeliveryModel)
        receipt = DirectoryObservationModel
        progress = DirectoryProgressModel
        refusal = KafkaQuarantineModel

        processed_command = and_(
            refusal.status == QuarantineStatus.ADMITTED,
            refusal.admitted_event_id == command.event_id,
            command.subscription == InboxSubscription.COMMAND,
            command.source_context == "Collector",
            command.status == MessageStatus.PROCESSED,
            command.processed_at.is_not(None),
        )

        guild_ready = and_(
            page.c.scope == BarrierScope.GUILD,
            command.aggregate_type == "DiscordObservation",
            command.queue_key == page.c.scope_key,
            or_(
                page.c.command_delivery_id.is_(None),
                page.c.command_delivery_id == command.id,
            ),
            or_(
                receipt.command_delivery_id.is_(None),
                receipt.command_delivery_id == command.id,
            ),
            receipt.command_applied,
            progress.applied_position >= page.c.first_blocked_position,
            or_(
                receipt.evidence_delivery_id.is_(None),
                evidence.status == MessageStatus.PROCESSED,
            ),
        )

        coverage_ready = and_(
            page.c.scope == BarrierScope.PARTITION,
            page.c.awaiting_route,
            command.aggregate_type == "CollectionCoverage",
        )

        statement = (
            select(
                page.c.id,
                page.c.scope_key,
                page.c.through,
                refusal.id.label("quarantine_id"),
                refusal.version,
                refusal.admitted_event_id,
                command.id.label("command_id"),
                guild_ready.label("guild_ready"),
                coverage_ready.label("coverage_ready"),
            )
            .select_from(page)
            .outerjoin(refusal, refusal.id == page.c.quarantine_id)
            .outerjoin(command, processed_command)
            .outerjoin(
                receipt,
                and_(
                    receipt.guild_id == page.c.scope_key,
                    receipt.stream_position == page.c.first_blocked_position,
                    receipt.event_id == command.event_id,
                ),
            )
            .outerjoin(progress, progress.guild_id == receipt.guild_id)
            .outerjoin(evidence, evidence.id == receipt.evidence_delivery_id)
            .order_by(page.c.id)
        )

        async with self._sessions.begin() as session:
            rows = (await session.execute(statement)).all()

        candidates: list[BarrierCandidate] = []

        for row in rows:
            if not row.guild_ready and not row.coverage_ready:
                continue

            decision = QuarantineDecision(
                id=row.quarantine_id,
                status=QuarantineStatus.ADMITTED,
                version=row.version,
                admitted_event_id=row.admitted_event_id,
            )

            if row.guild_ready:
                candidates.append(
                    GuildBarrierCandidate(
                        guild_id=row.scope_key,
                        command_id=row.command_id,
                        decision=decision,
                    )
                )
            else:
                candidates.append(
                    CoverageBarrierCandidate(
                        barrier_id=row.id,
                        command_id=row.command_id,
                        decision=decision,
                    )
                )

        continuation = None

        if rows and len(rows) == size and rows[-1].id < rows[-1].through:
            continuation = BarrierCursor(after=rows[-1].id, through=rows[-1].through)

        return BarrierPage(candidates=tuple(candidates), cursor=continuation)
