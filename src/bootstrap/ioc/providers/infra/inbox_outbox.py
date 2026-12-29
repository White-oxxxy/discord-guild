import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass

from dishka import Provider, Scope, provide
from sqlalchemy.ext.asyncio import AsyncEngine

from src.application.ports.transactional_manager import TransactionalManager
from src.bootstrap.config import Config
from src.infra.adapters.circuit_breaker.breaker import CircuitBreaker
from src.infra.adapters.inbox_outbox.adapters.barrier_reader import (
    SQLAlchemyBarrierPageReader,
)
from src.infra.adapters.inbox_outbox.adapters.barrier_resolution import (
    SQLAlchemyBarrierResolutionAdapter,
)
from src.infra.adapters.inbox_outbox.adapters.barrier_review import (
    SQLAlchemyBarrierReviewReader,
)
from src.infra.adapters.inbox_outbox.adapters.candidate_reader import (
    SQLAlchemyInboxCandidateReader,
    SQLAlchemyInboxPageReader,
)
from src.infra.adapters.inbox_outbox.adapters.checkpoint import (
    SQLAlchemyKafkaCheckpointAdapter,
)
from src.infra.adapters.inbox_outbox.adapters.coverage_release import (
    SQLAlchemyCoverageBarrierAdapter,
)
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.adapters.outbox import SQLAlchemyOutboxAdapter
from src.infra.adapters.inbox_outbox.adapters.quarantine import (
    SQLAlchemyQuarantineAdapter,
)
from src.infra.adapters.inbox_outbox.candidates.buffer import InboxCandidateBuffer
from src.infra.adapters.inbox_outbox.candidates.selector import InboxCandidateSelector
from src.infra.adapters.inbox_outbox.config.settings import InboxSettings
from src.infra.adapters.inbox_outbox.mappers import OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.candidate_reader import (
    InboxCandidateReader,
    InboxPageReader,
)
from src.infra.adapters.inbox_outbox.ports.checkpoint import KafkaCheckpointStore
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.inbox_outbox.ports.quarantine import (
    BarrierPageReader,
    CoverageBarrierRelease,
    Quarantine,
)
from src.infra.adapters.inbox_outbox.ports.review import (
    BarrierResolution,
    BarrierReviewAuthorizer,
    BarrierReviewReader,
)
from src.infra.adapters.inbox_outbox.processors.barriers import (
    BarrierReconciler,
    BarrierSignal,
)
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.receipt import KafkaInboxWriter
from src.infra.adapters.inbox_outbox.processors.resilient import (
    InboxCircuitBreaker,
    ResilientInboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.review import RejectedCommandReview
from src.infra.adapters.inbox_outbox.review.authorization import (
    DisabledBarrierReviewAuthorizer,
)
from src.infra.adapters.inbox_outbox.review.inspector import BarrierInspector
from src.infra.adapters.inbox_outbox.writing.writer import OutboxBatchWriter
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.adapters.metrics.inbox import InboxMetrics
from src.infra.adapters.observations.coverage.handler import CoverageChangedHandler
from src.infra.adapters.observations.directory import DirectoryObservationHandler
from src.infra.adapters.observations.directory_sync.handler import (
    DirectorySyncObservedHandler,
)
from src.infra.adapters.observations.member.evidence import (
    MemberEvidenceObservedHandler,
)
from src.infra.adapters.observations.member.handler import MemberObservedHandler
from src.infra.adapters.observations.member_audit.handler import (
    MemberAuditObservedHandler,
)
from src.infra.adapters.observations.role.handler import RoleObservedHandler
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.availability import is_database_unavailable
from src.infra.db.factory import CockroachSessionFactory
from src.infra.projections.directory import DirectoryPositionProjection


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class InboxSelectors:
    command: InboxCandidateSelector
    evidence: InboxCandidateSelector


class QueueStorageProvider(Provider):
    receipt = provide(KafkaInboxWriter, scope=Scope.REQUEST)
    checkpoints = provide(
        SQLAlchemyKafkaCheckpointAdapter,
        provides=KafkaCheckpointStore,
        scope=Scope.REQUEST,
    )
    candidates = provide(
        SQLAlchemyInboxCandidateReader,
        provides=InboxCandidateReader,
        scope=Scope.REQUEST,
    )
    quarantine = provide(
        SQLAlchemyQuarantineAdapter, provides=Quarantine, scope=Scope.REQUEST
    )
    inbox = provide(SQLAlchemyInboxAdapter, provides=Inbox, scope=Scope.REQUEST)
    outbox = provide(SQLAlchemyOutboxAdapter, provides=Outbox, scope=Scope.REQUEST)

    @provide(scope=Scope.APP)
    def outbox_writer(
        self, config: Config, events: OutboxEventMapper
    ) -> OutboxBatchWriter | None:
        if config.outbox is None or not config.outbox.write.enabled:
            return None

        return OutboxBatchWriter(
            _settings=config.outbox.write,
            _router=KafkaEventRouter(),
            _events=events,
        )


class InboxOutboxProvider(Provider):
    barrier_inspector = provide(BarrierInspector, scope=Scope.APP)
    barrier_review = provide(
        SQLAlchemyBarrierReviewReader, provides=BarrierReviewReader, scope=Scope.APP
    )
    barrier_authorizer = provide(
        DisabledBarrierReviewAuthorizer,
        provides=BarrierReviewAuthorizer,
        scope=Scope.REQUEST,
    )
    barrier_resolution = provide(
        SQLAlchemyBarrierResolutionAdapter,
        provides=BarrierResolution,
        scope=Scope.REQUEST,
    )

    coverage_release = provide(
        SQLAlchemyCoverageBarrierAdapter,
        provides=CoverageBarrierRelease,
        scope=Scope.REQUEST,
    )
    reconciliation = provide(BarrierReconciler, scope=Scope.REQUEST)

    @provide(scope=Scope.APP)
    def barrier_signal(self) -> BarrierSignal:
        return BarrierSignal(asyncio.Event())

    @provide(scope=Scope.APP)
    def barrier_pages(
        self, engine: AsyncEngine, factory: CockroachSessionFactory
    ) -> BarrierPageReader:
        return SQLAlchemyBarrierPageReader(
            _sessions=factory.create_inbox_page_sessionmaker(engine)
        )

    @provide(scope=Scope.APP)
    def pages(
        self, engine: AsyncEngine, factory: CockroachSessionFactory
    ) -> InboxPageReader:
        return SQLAlchemyInboxPageReader(
            _sessions=factory.create_inbox_page_sessionmaker(engine)
        )

    @provide(scope=Scope.APP)
    def inbox_breaker(self, settings: InboxSettings) -> InboxCircuitBreaker:
        return InboxCircuitBreaker(
            CircuitBreaker(
                settings=settings.circuit_breaker,
                is_unavailable=is_database_unavailable,
            )
        )

    @provide(scope=Scope.REQUEST)
    def resilient[T: InboxProcessor](
        self, processor: T, breaker: InboxCircuitBreaker
    ) -> ResilientInboxProcessor[T]:
        return ResilientInboxProcessor(_processor=processor, _breaker=breaker)

    @provide(scope=Scope.APP)
    async def selectors(
        self, settings: InboxSettings, metrics: dict[InboxSubscription, InboxMetrics]
    ) -> AsyncIterator[InboxSelectors]:
        selectors = InboxSelectors(
            command=InboxCandidateSelector(
                buffer=InboxCandidateBuffer(
                    settings=settings, metrics=metrics.get(InboxSubscription.COMMAND)
                ),
                subscription=InboxSubscription.COMMAND,
            ),
            evidence=InboxCandidateSelector(
                buffer=InboxCandidateBuffer(
                    settings=settings, metrics=metrics.get(InboxSubscription.EVIDENCE)
                ),
                subscription=InboxSubscription.EVIDENCE,
            ),
        )

        try:
            yield selectors
        finally:
            selectors.command.reset()
            selectors.evidence.reset()

    member_evidence = provide(MemberEvidenceObservedHandler, scope=Scope.REQUEST)
    member_observed = provide(MemberObservedHandler, scope=Scope.REQUEST)
    directory_sync_observed = provide(DirectorySyncObservedHandler, scope=Scope.REQUEST)
    member_audit_observed = provide(MemberAuditObservedHandler, scope=Scope.REQUEST)
    role_observed = provide(RoleObservedHandler, scope=Scope.REQUEST)
    coverage_changed = provide(CoverageChangedHandler, scope=Scope.REQUEST)
    positions = provide(DirectoryPositionProjection, scope=Scope.REQUEST)
    directory = provide(DirectoryObservationHandler, scope=Scope.REQUEST)
    review = provide(RejectedCommandReview, scope=Scope.REQUEST)

    @provide(scope=Scope.REQUEST)
    def processor(
        self,
        inbox: Inbox,
        reader: InboxPageReader,
        selectors: InboxSelectors,
        manager: TransactionalManager,
        handler: DirectoryObservationHandler,
        retry: TransactionRetry,
        signal: BarrierSignal,
    ) -> InboxProcessor:
        return InboxProcessor(
            inbox,
            manager,
            handler.handle,
            reader,
            subscription=InboxSubscription.COMMAND,
            selector=selectors.command,
            _retry=retry,
            _barrier_signal=signal,
        )

    @provide(scope=Scope.REQUEST)
    def evidence_processor(
        self,
        inbox: Inbox,
        reader: InboxPageReader,
        selectors: InboxSelectors,
        manager: TransactionalManager,
        handler: MemberEvidenceObservedHandler,
        retry: TransactionRetry,
        signal: BarrierSignal,
    ) -> EvidenceInboxProcessor:
        return EvidenceInboxProcessor(
            inbox,
            manager,
            handler.handle,
            reader,
            selector=selectors.evidence,
            _retry=retry,
            _barrier_signal=signal,
        )
