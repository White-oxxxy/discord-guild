from datetime import UTC, datetime
from uuid import UUID, uuid4

from src.domain.event.member import GuildMemberJoinedDomainEvent
from src.domain.event_store.base import AggregateType
from src.infra.db.models.event_store import AggregateStreamModel, DomainEventModel


def make_stream(
    aggregate_type: AggregateType = AggregateType.GUILD_MEMBER,
    stream_key: str = '["11","22"]',
) -> AggregateStreamModel:
    return AggregateStreamModel(
        aggregate_id=uuid4(),
        aggregate_type=aggregate_type.value,
        stream_key=stream_key,
    )


def make_event_model(
    aggregate_id: UUID,
    *,
    version: int = 1,
    observation_id: UUID | None = None,
) -> DomainEventModel:
    return DomainEventModel(
        aggregate_id=aggregate_id,
        aggregate_version=version,
        event_id=uuid4(),
        event_type=GuildMemberJoinedDomainEvent.event_name,
        schema_version=1,
        created_at=datetime(2026, 12, 2, tzinfo=UTC),
        observation_id=observation_id,
        payload={"key": {"guild_id": "11", "user_id": "22"}},
    )
