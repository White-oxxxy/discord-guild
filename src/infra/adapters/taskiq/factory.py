from dataclasses import dataclass
from ssl import create_default_context

from src.infra.adapters.taskiq.broker import KafkaOptions, TaskiqKafkaBroker
from src.infra.adapters.taskiq.settings import TaskiqKafkaSettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class TaskiqKafkaBrokerFactory:
    _settings: TaskiqKafkaSettings

    def create(self) -> TaskiqKafkaBroker:
        settings = self._settings
        options: KafkaOptions = {
            "bootstrap_servers": ",".join(settings.bootstrap_servers),
            "client_id": settings.client_id,
        }

        if settings.sasl_username and settings.sasl_password:
            options.update(
                security_protocol="SASL_SSL",
                ssl_context=create_default_context(),
                sasl_mechanism="PLAIN",
                sasl_plain_username=settings.sasl_username,
                sasl_plain_password=settings.sasl_password,
            )

        return TaskiqKafkaBroker(settings=settings, options=options)
