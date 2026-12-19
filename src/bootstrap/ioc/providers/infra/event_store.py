from dishka import Provider, Scope, provide

from src.domain.event_store.base import EventStore
from src.infra.adapters.event_store.adapter import SQLAlchemyEventStoreAdapter


class EventStoreProvider(Provider):
    event_store = provide(
        SQLAlchemyEventStoreAdapter,
        provides=EventStore,
        scope=Scope.REQUEST,
    )
