import tomllib
from hashlib import sha256
from pathlib import Path
from uuid import UUID

from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


class KafkaRoutingError(ValueError):
    pass


class KafkaEventRouter:
    def __init__(self) -> None:
        path = Path(__file__).with_name("protobuf") / "events.lock"
        catalog = tomllib.loads(path.read_text())
        if (
            sha256(path.with_suffix(".pb").read_bytes()).hexdigest()
            != catalog["sha256"]
        ):
            raise KafkaRoutingError("Unexpected Protobuf descriptor checksum")

        self._routes: dict[tuple[str, str, int, str, str], tuple[str, list[str]]] = {}
        for topic, route in catalog["topics"].items():
            version = topic.rsplit(".", 1)[1]
            for name in route["events"]:
                identity = catalog["events"][version][name]
                key = (
                    identity["source_context"],
                    identity["event_type"],
                    int(version[1:]),
                    identity["aggregate_type"],
                    name,
                )
                self._routes[key] = topic, route["key_fields"]

    def topics(self, contracts: set[str]) -> tuple[str, ...]:
        return tuple(
            sorted(
                {
                    topic
                    for identity, (topic, _) in self._routes.items()
                    if identity[4] in contracts
                }
            )
        )

    def route(self, event: BaseIntegrationEvent) -> tuple[str, str]:
        identity = (
            event.source_context,
            event.event_type,
            event.event_version,
            event.aggregate_type,
            type(event).__name__,
        )
        route = self._routes.get(identity)
        if route is None or type(event.event_version) is not int:
            raise KafkaRoutingError("Unknown event contract")

        topic, fields = route
        parts: list[str] = []
        for field in fields:
            value = getattr(event, field, None)
            if isinstance(value, UUID):
                value = str(value)
            if not isinstance(value, str) or not value.strip() or ":" in value:
                raise KafkaRoutingError(f"Invalid Kafka key field {field}")
            parts.append(value)

        return topic, ":".join(parts)
