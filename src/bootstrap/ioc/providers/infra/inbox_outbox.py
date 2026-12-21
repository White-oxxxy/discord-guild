from dishka import Provider, Scope, provide

from src.application.ports.transactional_manager import TransactionalManager
from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.adapters.outbox import SQLAlchemyOutboxAdapter
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox
from src.infra.adapters.inbox_outbox.processors.inbox import (
    EvidenceInboxProcessor,
    InboxProcessor,
)
from src.infra.adapters.inbox_outbox.processors.review import RejectedCommandReview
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
from src.infra.projections.directory import DirectoryPositionProjection


class InboxOutboxProvider(Provider):
    inbox = provide(SQLAlchemyInboxAdapter, provides=Inbox, scope=Scope.REQUEST)
    outbox = provide(SQLAlchemyOutboxAdapter, provides=Outbox, scope=Scope.REQUEST)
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
        manager: TransactionalManager,
        handler: DirectoryObservationHandler,
        retry: TransactionRetry,
    ) -> InboxProcessor:
        return InboxProcessor(
            inbox,
            manager,
            handler.handle,
            subscription=InboxSubscription.COMMAND,
            _retry=retry,
        )

    @provide(scope=Scope.REQUEST)
    def evidence_processor(
        self,
        inbox: Inbox,
        manager: TransactionalManager,
        handler: MemberEvidenceObservedHandler,
        retry: TransactionRetry,
    ) -> EvidenceInboxProcessor:
        return EvidenceInboxProcessor(inbox, manager, handler.handle, _retry=retry)
