from dishka import Provider, Scope, provide

from src.domain.event_store.base import EventStore
from src.infra.adapters.event_store.adapter import SQLAlchemyEventStoreAdapter
from src.infra.adapters.event_store.metrics import ReviewMetrics
from src.infra.adapters.event_store.processor import (
    MemberReassessmentProcessor,
    MemberReevaluationProcessor,
)
from src.infra.adapters.event_store.reassessment import MemberReassessmentQueue
from src.infra.adapters.event_store.reevaluation import MemberReevaluationQueue
from src.infra.adapters.event_store.sequences import EventSequences
from src.infra.projections.member_audit import MemberAuditProjection
from src.infra.projections.member_open_reconciliation import (
    MemberOpenReconciliationProjection,
)
from src.infra.projections.member_reconciliation import MemberReconciliationProjection
from src.infra.projections.member_role import ActiveMemberRoleProjection


class EventStoreProvider(Provider):
    metrics = provide(ReviewMetrics, scope=Scope.APP)
    reassessment_processor = provide(MemberReassessmentProcessor, scope=Scope.REQUEST)
    reevaluation_processor = provide(MemberReevaluationProcessor, scope=Scope.REQUEST)
    reassessment_queue = provide(MemberReassessmentQueue, scope=Scope.REQUEST)
    reevaluation_queue = provide(MemberReevaluationQueue, scope=Scope.REQUEST)
    open_reconciliations = provide(
        MemberOpenReconciliationProjection, scope=Scope.REQUEST
    )
    sequences = provide(EventSequences, scope=Scope.REQUEST)
    member_audit = provide(MemberAuditProjection, scope=Scope.REQUEST)
    member_reconciliation = provide(MemberReconciliationProjection, scope=Scope.REQUEST)
    member_roles = provide(ActiveMemberRoleProjection, scope=Scope.REQUEST)
    event_store = provide(
        SQLAlchemyEventStoreAdapter,
        provides=EventStore,
        scope=Scope.REQUEST,
    )
