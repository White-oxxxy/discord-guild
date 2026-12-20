from dishka import Provider, Scope, provide

from src.application.ports.history_position_allocator import HistoryPositionAllocator
from src.infra.adapters.history.position_allocator import (
    SQLAlchemyHistoryPositionAllocator,
)


class HistoryProvider(Provider):
    position_allocator = provide(
        SQLAlchemyHistoryPositionAllocator,
        provides=HistoryPositionAllocator,
        scope=Scope.REQUEST,
    )
