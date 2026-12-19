from dishka import Provider, Scope, provide

from src.application.ports.event_bus import EventBus
from src.infra.adapters.event_bus import EventBusAdapter


class EventBusProvider(Provider):
    event_bus = provide(
        EventBusAdapter,
        provides=EventBus,
        scope=Scope.REQUEST,
    )
