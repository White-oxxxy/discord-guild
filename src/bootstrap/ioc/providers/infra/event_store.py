from dishka import Provider, Scope, provide

from src.domain.event_store.base import EventStore
from src.infra.adapters.event_store.adapter import SQLAlchemyEventStoreAdapter
from src.infra.adapters.event_store.sequences import EventSequences
from src.infra.projections.member_audit import MemberAuditProjection
from src.infra.projections.member_role import ActiveMemberRoleProjection


class EventStoreProvider(Provider):
    sequences = provide(EventSequences, scope=Scope.REQUEST)
    member_audit = provide(MemberAuditProjection, scope=Scope.REQUEST)
    member_roles = provide(ActiveMemberRoleProjection, scope=Scope.REQUEST)
    event_store = provide(
        SQLAlchemyEventStoreAdapter,
        provides=EventStore,
        scope=Scope.REQUEST,
    )
