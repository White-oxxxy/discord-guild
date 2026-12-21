from dishka.integrations.taskiq import setup_dishka
from taskiq import TaskiqEvents, TaskiqState

from src.bootstrap.config import load_process_config
from src.bootstrap.ioc.container import create_container
from src.bootstrap.ioc.providers.presentation.taskiq import ReviewProvider
from src.infra.adapters.log.main import configure_logging
from src.infra.adapters.metrics.factory import MetricsServer
from src.infra.adapters.taskiq.broker import TaskiqKafkaBroker
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.exception import ConfigError
from src.presentation.taskiq.tasks import register_tasks


def create_worker() -> TaskiqKafkaBroker:
    config = load_process_config("worker")

    if config.taskiq is None or config.worker is None:
        raise ConfigError("Missing worker configuration")

    configure_logging(config.logging)
    broker = TaskiqKafkaBrokerFactory(_settings=config.taskiq).create()
    broker.is_worker_process = True
    register_tasks(broker, config.taskiq)

    container = create_container(ReviewProvider(), config=config)
    broker.state.container = container
    setup_dishka(container, broker)

    @broker.on_event(TaskiqEvents.WORKER_STARTUP)
    async def start_metrics(state: TaskiqState) -> None:
        if config.metrics is not None and config.metrics.enabled:
            await container.get(MetricsServer)

    @broker.on_event(TaskiqEvents.WORKER_SHUTDOWN)
    async def close_container(state: TaskiqState) -> None:
        await container.close()

    return broker
