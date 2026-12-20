from decimal import Decimal
from uuid import UUID

from sqlalchemy import ARRAY, CheckConstraint, Numeric, UniqueConstraint, Uuid
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from src.infra.db.models.base import Int64, Timestamp


class BaseModel(DeclarativeBase): ...


class HistoryPositionModel(BaseModel):
    __tablename__ = "history_positions"

    guild_id: Mapped[str] = mapped_column(primary_key=True)
    last_position: Mapped[Decimal] = mapped_column(Numeric(20, 0))

    __table_args__ = (
        CheckConstraint("last_position BETWEEN 1 AND 18446744073709551615"),
    )


class MemberHistoryModel(BaseModel):
    __tablename__ = "member_history"

    guild_id: Mapped[str] = mapped_column(primary_key=True)
    fact_id: Mapped[UUID] = mapped_column(primary_key=True)
    revision: Mapped[Int64] = mapped_column(primary_key=True)
    stream_position: Mapped[Decimal] = mapped_column(Numeric(20, 0))

    user_id: Mapped[str]
    membership_id: Mapped[UUID]
    role_id: Mapped[str | None]
    action: Mapped[str]
    retracted: Mapped[bool]
    correction_reason: Mapped[str | None]

    event_id: Mapped[UUID] = mapped_column(unique=True)
    event_type: Mapped[str]
    event_version: Mapped[Int64]
    source_context: Mapped[str]
    aggregate_id: Mapped[UUID]
    aggregate_type: Mapped[str]
    aggregate_version: Mapped[Int64]

    observation_id: Mapped[UUID]
    source: Mapped[str]
    delivery: Mapped[str]
    supporting_observation_ids: Mapped[list[UUID]] = mapped_column(ARRAY(Uuid()))

    observed_at: Mapped[Timestamp]
    recorded_at: Mapped[Timestamp]
    occurred_at: Mapped[Timestamp | None]
    last_confirmed_at: Mapped[Timestamp | None]
    first_conflicting_at: Mapped[Timestamp | None]

    __table_args__ = (
        UniqueConstraint("guild_id", "stream_position"),
        CheckConstraint("revision BETWEEN 1 AND 4294967295"),
        CheckConstraint("event_version BETWEEN 1 AND 4294967295"),
        CheckConstraint("aggregate_version > 0"),
        CheckConstraint("stream_position BETWEEN 1 AND 18446744073709551615"),
        CheckConstraint(
            "(event_type = 'guild.membership.recorded' AND role_id IS NULL "
            "AND action IN ('discovered', 'joined', 'left')) OR "
            "(event_type = 'guild.member_role.recorded' AND role_id IS NOT NULL "
            "AND action IN ('initial', 'assigned', 'removed', 'role_deleted', 'membership_ended'))"
        ),
    )
