from datetime import (
    UTC,
    datetime,
)
from typing import Any
from uuid import UUID

from sqlalchemy import ForeignKey, Index, UniqueConstraint
from sqlalchemy.orm import (
    Mapped,
    mapped_column,
    relationship,
)
from sqlalchemy.sql.sqltypes import (
    JSON,
    DateTime,
    Enum,
)

from src.domain.uuid7 import uuid7_native
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.db.models.base import BaseModel, Int64, TimedBaseModel, Timestamp


class InboxMessageModel(BaseModel):
    __tablename__ = "inbox_messages"

    event_id: Mapped[UUID] = mapped_column(primary_key=True)
    event_type: Mapped[str] = mapped_column(nullable=False)
    event_version: Mapped[int] = mapped_column(
        nullable=False,
        default=1,
        server_default="1",
    )
    aggregate_id: Mapped[str] = mapped_column(nullable=False)
    aggregate_type: Mapped[str] = mapped_column(nullable=False)
    aggregate_version: Mapped[int | None] = mapped_column(nullable=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    source_context: Mapped[str] = mapped_column(nullable=False)
    event_created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        nullable=False,
    )


class InboxDeliveryModel(TimedBaseModel):
    __tablename__ = "inbox_deliveries"

    id: Mapped[UUID] = mapped_column(
        primary_key=True,
        default=uuid7_native,
    )
    subscription: Mapped[InboxSubscription] = mapped_column(
        Enum(
            InboxSubscription,
            values_callable=lambda subscriptions: [
                item.value for item in subscriptions
            ],
            native_enum=False,
            create_constraint=True,
            name="ck_inbox_delivery_subscription",
        )
    )
    event_id: Mapped[UUID] = mapped_column(ForeignKey("inbox_messages.event_id"))
    message: Mapped[InboxMessageModel] = relationship(lazy="selectin", viewonly=True)
    source_context: Mapped[str] = mapped_column()
    aggregate_type: Mapped[str] = mapped_column()
    queue_key: Mapped[str] = mapped_column()
    event_created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    status: Mapped[MessageStatus] = mapped_column(
        Enum(MessageStatus, name="inbox_message_status"),
        default=MessageStatus.PENDING,
        nullable=False,
    )
    processed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    retry_key: Mapped[str | None] = mapped_column()
    failure_count: Mapped[Int64] = mapped_column(server_default="0")
    next_attempt_at: Mapped[Timestamp | None] = mapped_column()
    last_error_code: Mapped[str | None]

    __table_args__ = (
        Index(
            "ix_inbox_deferred",
            subscription,
            next_attempt_at,
            source_context,
            aggregate_type,
            queue_key,
            event_created_at,
            id,
            postgresql_where=next_attempt_at.is_not(None)
            & (status == MessageStatus.PENDING),
        ),
        Index(
            "ix_inbox_retry_key",
            subscription,
            retry_key,
            postgresql_where=retry_key.is_not(None),
        ),
        UniqueConstraint(
            "subscription", "event_id", name="uq_inbox_subscription_event"
        ),
        Index(
            "ix_inbox_partition_head",
            subscription,
            source_context,
            aggregate_type,
            queue_key,
            event_created_at,
            id,
            postgresql_where=status.in_(
                (MessageStatus.PENDING, MessageStatus.PROCESSING)
            ),
        ),
        Index(
            "ix_inbox_partition_queue",
            subscription,
            event_created_at,
            id,
            source_context,
            aggregate_type,
            queue_key,
            postgresql_where=status.in_(
                (MessageStatus.PENDING, MessageStatus.PROCESSING)
            ),
        ),
    )
