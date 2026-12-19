from typing import Any
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    Index,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.infra.db.models.base import BaseModel, Int64, Timestamp


class AggregateStreamModel(BaseModel):
    __tablename__ = "aggregate_streams"

    aggregate_id: Mapped[UUID] = mapped_column(primary_key=True)
    aggregate_type: Mapped[str]
    stream_key: Mapped[str]
    current_version: Mapped[Int64] = mapped_column(default=0)
    created_at: Mapped[Timestamp] = mapped_column(server_default=func.now())
    updated_at: Mapped[Timestamp] = mapped_column(
        server_default=func.now(),
        onupdate=func.now(),
    )

    __table_args__ = (
        UniqueConstraint("aggregate_type", "stream_key"),
        CheckConstraint("current_version >= 0"),
    )


class DomainEventModel(BaseModel):
    __tablename__ = "domain_events"

    aggregate_id: Mapped[UUID] = mapped_column(
        ForeignKey("aggregate_streams.aggregate_id"),
        primary_key=True,
    )
    aggregate_version: Mapped[Int64] = mapped_column(primary_key=True)
    event_id: Mapped[UUID] = mapped_column(unique=True)
    event_type: Mapped[str]
    schema_version: Mapped[Int64]
    created_at: Mapped[Timestamp]
    recorded_at: Mapped[Timestamp] = mapped_column(server_default=func.now())
    observation_id: Mapped[UUID | None]
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)

    __table_args__ = (
        CheckConstraint("aggregate_version >= 0"),
        CheckConstraint("schema_version > 0"),
        Index("ix_domain_events_observation", "observation_id", "aggregate_id"),
    )
