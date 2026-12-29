from datetime import (
    UTC,
    datetime,
)
from typing import Any
from uuid import UUID

from sqlalchemy import CheckConstraint, Index, UniqueConstraint
from sqlalchemy.orm import (
    Mapped,
    mapped_column,
)
from sqlalchemy.sql.sqltypes import (
    JSON,
    DateTime,
    Enum,
)

from src.domain.uuid7 import uuid7_native
from src.infra.adapters.inbox_outbox.message import MessageStatus
from src.infra.db.models.base import BaseModel, Int64, TimedBaseModel


class OutboxMessageModel(TimedBaseModel):
    __tablename__ = "outbox"

    id: Mapped[UUID] = mapped_column(
        primary_key=True,
        default=uuid7_native,
    )
    event_id: Mapped[UUID] = mapped_column(
        unique=True,
        nullable=False,
    )
    event_type: Mapped[str] = mapped_column(nullable=False)
    event_version: Mapped[int] = mapped_column(
        nullable=False,
        default=1,
        server_default="1",
    )
    aggregate_id: Mapped[str] = mapped_column(nullable=False)
    aggregate_type: Mapped[str] = mapped_column(nullable=False)
    aggregate_version: Mapped[int | None] = mapped_column(nullable=True)
    ordering_key: Mapped[str | None] = mapped_column(nullable=True)
    ordering_position: Mapped[Int64 | None] = mapped_column(nullable=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    source_context: Mapped[str] = mapped_column(nullable=False)
    status: Mapped[MessageStatus] = mapped_column(
        Enum(MessageStatus, name="outbox_message_status"),
        default=MessageStatus.PENDING,
        nullable=False,
    )
    event_created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        nullable=False,
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    __table_args__ = (
        CheckConstraint(
            "(ordering_key IS NULL AND ordering_position IS NULL) OR "
            "(ordering_key IS NOT NULL AND trim(ordering_key) <> '' "
            "AND ordering_position IS NOT NULL AND ordering_position > 0)",
            name="ck_outbox_ordering",
        ),
        UniqueConstraint(
            "ordering_key",
            "ordering_position",
            name="uq_outbox_ordering",
        ),
        Index(
            "ix_outbox_active_positions",
            ordering_key,
            ordering_position,
            postgresql_include=["event_created_at"],
            postgresql_where=status != MessageStatus.PUBLISHED,
        ),
        Index(
            "ix_outbox_active_queue",
            event_created_at,
            id,
            source_context,
            aggregate_type,
            aggregate_id,
            postgresql_where=status.in_(
                (MessageStatus.PENDING, MessageStatus.PROCESSING)
            ),
        ),
        Index(
            "ix_outbox_event_id_processing",
            "event_id",
            postgresql_where=(status == MessageStatus.PROCESSING),
        ),
    )


class OutboxCounterModel(BaseModel):
    __tablename__ = "outbox_counters"

    ordering_key: Mapped[str] = mapped_column(primary_key=True)
    last_position: Mapped[Int64] = mapped_column(nullable=False)

    __table_args__ = (
        CheckConstraint(
            "trim(ordering_key) <> '' AND last_position > 0",
            name="ck_outbox_counter",
        ),
    )
