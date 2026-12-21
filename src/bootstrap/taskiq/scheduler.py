from taskiq import TaskiqScheduler
from taskiq.schedule_sources import LabelScheduleSource

from src.bootstrap.config import load_process_config
from src.infra.adapters.log.main import configure_logging
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.exception import ConfigError
from src.presentation.taskiq.middlewares.timestamp import SignalTimestampMiddleware
from src.presentation.taskiq.tasks import register_tasks


def create_scheduler() -> TaskiqScheduler:
    config = load_process_config("scheduler")

    if config.taskiq is None or config.scheduler is None:
        raise ConfigError("Missing scheduler configuration")

    configure_logging(config.logging)
    broker = TaskiqKafkaBrokerFactory(_settings=config.taskiq).create()
    broker.add_middlewares(SignalTimestampMiddleware())
    register_tasks(
        broker,
        config.taskiq,
        interval_seconds=config.scheduler.interval_seconds,
    )

    return TaskiqScheduler(broker, [LabelScheduleSource(broker)])
