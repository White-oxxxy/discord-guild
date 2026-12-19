from dataclasses import dataclass, field
from typing import Literal

from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildDirectoryIntegrationEvent(BaseIntegrationEvent):
    source_context: Literal["GuildDirectory"] = "GuildDirectory"
    aggregate_version: int = field()
