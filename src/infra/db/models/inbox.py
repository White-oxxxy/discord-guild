from datetime import (
    UTC,
    datetime,
)
from typing import Any
from uuid import UUID

from sqlalchemy import Computed, FetchedValue, Index, UniqueConstraint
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
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.db.models.base import TimedBaseModel


class InboxMessageModel(TimedBaseModel):
    __tablename__ = "inbox"
    __mapper_args__ = {"eager_defaults": False}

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
            name="ck_inbox_subscription",
        )
    )
    event_id: Mapped[UUID] = mapped_column(nullable=False)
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
    status: Mapped[MessageStatus] = mapped_column(
        Enum(MessageStatus, name="inbox_message_status"),
        default=MessageStatus.PENDING,
        nullable=False,
    )
    event_created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=lambda: datetime.now(UTC),
        nullable=False,
    )
    processed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    retry_key: Mapped[str | None] = mapped_column(server_default=FetchedValue())
    queue_key: Mapped[str] = mapped_column(
        Computed(
            "CASE WHEN subscription = 'command' AND aggregate_type = 'DiscordObservation' "
            "THEN coalesce(payload->>'guild_id', aggregate_id) ELSE aggregate_id END",
            persisted=True,
        )
    )

    __table_args__ = (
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
