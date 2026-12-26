from decimal import Decimal
from uuid import UUID

from sqlalchemy import CheckConstraint, Index, Numeric, UniqueConstraint, true
from sqlalchemy.orm import Mapped, mapped_column

from src.infra.db.models.base import BaseModel, Int64


class DirectoryObservationModel(BaseModel):
    __tablename__ = "directory_observations"

    guild_id: Mapped[str] = mapped_column(primary_key=True)
    stream_position: Mapped[Decimal] = mapped_column(Numeric(20, 0), primary_key=True)
    observation_id: Mapped[UUID]
    event_id: Mapped[UUID]
    event_type: Mapped[str]
    entity_id: Mapped[str | None]
    payload_sha256: Mapped[str | None]
    evidence_delivery_id: Mapped[UUID | None]
    command_delivery_id: Mapped[UUID | None]
    command_applied: Mapped[bool] = mapped_column(server_default=true())

    __table_args__ = (
        UniqueConstraint("guild_id", "observation_id"),
        UniqueConstraint("event_id", name="uq_directory_observations_event_id"),
        CheckConstraint("stream_position BETWEEN 1 AND 18446744073709551615"),
        CheckConstraint(
            "command_delivery_id IS NULL OR command_applied",
            name="ck_directory_command_delivery",
        ),
        Index(
            "ix_directory_observations_entity",
            "guild_id",
            "event_type",
            "entity_id",
            "stream_position",
        ),
    )


class DirectoryProgressModel(BaseModel):
    __tablename__ = "directory_progress"

    guild_id: Mapped[str] = mapped_column(primary_key=True)
    applied_position: Mapped[Decimal] = mapped_column(Numeric(20, 0))
    barrier_revision: Mapped[Int64] = mapped_column(server_default="0")

    __table_args__ = (
        CheckConstraint("applied_position BETWEEN 0 AND 18446744073709551615"),
    )
