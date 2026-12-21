from dishka import Provider, Scope, provide

from src.infra.adapters.circuit_breaker.breaker import CircuitBreaker
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.adapters.taskiq.settings import WorkerSettings
from src.infra.db.availability import is_database_unavailable


class TaskiqProvider(Provider):
    kafka_factory = provide(TaskiqKafkaBrokerFactory, scope=Scope.APP)

    @provide(scope=Scope.APP)
    def database_breaker(self, settings: WorkerSettings) -> CircuitBreaker:
        return CircuitBreaker(
            settings=settings.circuit_breaker,
            is_unavailable=is_database_unavailable,
        )
