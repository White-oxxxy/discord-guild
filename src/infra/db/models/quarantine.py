from decimal import Decimal
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    Enum,
    ForeignKey,
    Index,
    Numeric,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from src.domain.uuid7 import uuid7_native
from src.infra.adapters.inbox_outbox.quarantine import BarrierScope, QuarantineStatus
from src.infra.db.models.base import BaseModel, Int64, TimedBaseModel, Timestamp


class KafkaQuarantineModel(TimedBaseModel):
    __tablename__ = "kafka_quarantine"

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid7_native)
    cluster_id: Mapped[str]
    topic_id: Mapped[str]
    topic: Mapped[str]
    consumer_group: Mapped[str]
    partition: Mapped[Int64]
    offset: Mapped[Int64]

    key: Mapped[bytes | None]
    headers: Mapped[bytes]
    payload: Mapped[bytes | None]

    error_code: Mapped[str]
    status: Mapped[QuarantineStatus] = mapped_column(
        Enum(
            QuarantineStatus,
            values_callable=lambda statuses: [status.value for status in statuses],
            native_enum=False,
            create_constraint=True,
            name="ck_quarantine_status",
        )
    )
    attempts: Mapped[Int64] = mapped_column(server_default="0")
    version: Mapped[Int64] = mapped_column(server_default="0")
    next_attempt_at: Mapped[Timestamp | None]
    admitted_event_id: Mapped[UUID | None]

    __table_args__ = (
        UniqueConstraint(
            "cluster_id",
            "topic_id",
            "consumer_group",
            "partition",
            "offset",
            name="uq_quarantine_source_position",
        ),
        CheckConstraint(
            "trim(cluster_id) <> '' AND trim(topic_id) <> '' AND trim(topic) <> '' "
            "AND trim(consumer_group) <> '' AND trim(error_code) <> ''",
            name="ck_quarantine_source",
        ),
        CheckConstraint(
            '"partition" >= 0 AND "offset" >= 0 AND attempts >= 0 AND version >= 0',
            name="ck_quarantine_counters",
        ),
        CheckConstraint(
            "(status = 'waiting') = (next_attempt_at IS NOT NULL) "
            "AND (status = 'admitted') = (admitted_event_id IS NOT NULL)",
            name="ck_quarantine_state",
        ),
        Index(
            "ix_quarantine_ready",
            "next_attempt_at",
            "id",
            postgresql_where=text("status = 'waiting'"),
        ),
    )


class InboxProcessingBarrierModel(BaseModel):
    __tablename__ = "inbox_processing_barriers"

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid7_native)
    quarantine_id: Mapped[UUID] = mapped_column(ForeignKey("kafka_quarantine.id"))
    scope: Mapped[BarrierScope] = mapped_column(
        Enum(
            BarrierScope,
            values_callable=lambda scopes: [scope.value for scope in scopes],
            native_enum=False,
            create_constraint=True,
            name="ck_inbox_barrier_scope",
        )
    )
    scope_key: Mapped[str] = mapped_column(server_default="")
    first_blocked_position: Mapped[Decimal | None] = mapped_column(Numeric(20, 0))
    command_delivery_id: Mapped[UUID | None]
    awaiting_route: Mapped[bool] = mapped_column(server_default=text("false"))
    created_at: Mapped[Timestamp] = mapped_column(server_default=func.now())

    __table_args__ = (
        CheckConstraint(
            "(scope = 'guild' AND trim(scope_key) <> '') "
            "OR (scope <> 'guild' AND scope_key = '' AND first_blocked_position IS NULL)",
            name="ck_inbox_barrier_target",
        ),
        CheckConstraint(
            "first_blocked_position BETWEEN 1 AND 18446744073709551615",
            name="ck_inbox_barrier_position",
        ),
        CheckConstraint(
            "command_delivery_id IS NULL OR (scope = 'guild' AND first_blocked_position IS NOT NULL)",
            name="ck_inbox_barrier_delivery",
        ),
        CheckConstraint(
            "NOT awaiting_route OR scope = 'partition'",
            name="ck_inbox_barrier_route",
        ),
        Index(
            "ix_inbox_barrier_guild",
            "scope_key",
            "first_blocked_position",
            postgresql_where=text("scope = 'guild'"),
        ),
        UniqueConstraint(
            "quarantine_id",
            "scope",
            "scope_key",
            name="uq_inbox_barrier_target",
        ),
    )
