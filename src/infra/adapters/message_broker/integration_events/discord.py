from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID

from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DiscordObservation(BaseIntegrationEvent):
    source_context: Literal["Collector"] = "Collector"
    aggregate_type: Literal["DiscordObservation"] = "DiscordObservation"
    observation_id: UUID
    observed_at: datetime
    guild_id: str
