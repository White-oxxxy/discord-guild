from decimal import Decimal
from typing import Any
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    Index,
    Numeric,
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


class EventSequenceModel(BaseModel):
    __tablename__ = "event_sequences"

    sequence_name: Mapped[str] = mapped_column(primary_key=True)
    sequence_key: Mapped[str] = mapped_column(primary_key=True)
    last_position: Mapped[Decimal] = mapped_column(Numeric(20, 0))

    __table_args__ = (
        CheckConstraint("last_position BETWEEN 1 AND 18446744073709551615"),
    )


class EventSequenceEntryModel(BaseModel):
    __tablename__ = "event_sequence_entries"

    id: Mapped[UUID] = mapped_column(primary_key=True)
    domain_event_id: Mapped[UUID] = mapped_column(ForeignKey("domain_events.event_id"))
    sequence_name: Mapped[str]
    sequence_key: Mapped[str]
    position: Mapped[Decimal] = mapped_column(Numeric(20, 0))
    recorded_at: Mapped[Timestamp]

    __table_args__ = (
        UniqueConstraint("sequence_name", "sequence_key", "position"),
        UniqueConstraint("sequence_name", "sequence_key", "domain_event_id"),
        CheckConstraint("position BETWEEN 1 AND 18446744073709551615"),
    )
