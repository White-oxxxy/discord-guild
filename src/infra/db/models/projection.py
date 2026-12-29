from decimal import Decimal

from sqlalchemy import CheckConstraint, Numeric, func
from sqlalchemy.orm import Mapped, mapped_column

from src.infra.db.models.base import BaseModel, Int64, Timestamp


class _ProjectionKey:
    projection_group: Mapped[str] = mapped_column(primary_key=True)
    generation: Mapped[Int64] = mapped_column(primary_key=True)
    sequence_name: Mapped[str] = mapped_column(primary_key=True)
    sequence_key: Mapped[str] = mapped_column(primary_key=True)


_VALID_KEY = (
    "trim(projection_group) <> '' AND generation > 0 "
    "AND trim(sequence_name) <> '' AND trim(sequence_key) <> ''"
)


class ProjectionCheckpointModel(_ProjectionKey, BaseModel):
    __tablename__ = "projection_checkpoints"

    applied_position: Mapped[Decimal] = mapped_column(Numeric(20, 0))
    updated_at: Mapped[Timestamp] = mapped_column(
        server_default=func.now(),
        onupdate=func.now(),
    )

    __table_args__ = (
        CheckConstraint(_VALID_KEY, name="ck_projection_checkpoint_key"),
        CheckConstraint(
            "applied_position BETWEEN 0 AND 18446744073709551615",
            name="ck_projection_checkpoint_position",
        ),
    )


class ProjectionTargetModel(_ProjectionKey, BaseModel):
    __tablename__ = "projection_targets"

    target_position: Mapped[Decimal] = mapped_column(Numeric(20, 0))

    __table_args__ = (
        CheckConstraint(_VALID_KEY, name="ck_projection_target_key"),
        CheckConstraint(
            "target_position BETWEEN 1 AND 18446744073709551615",
            name="ck_projection_target_position",
        ),
    )


class ProjectionSignalLimitModel(BaseModel):
    __tablename__ = "projection_signal_limits"

    projection_group: Mapped[str] = mapped_column(primary_key=True)
    next_at: Mapped[Timestamp]
    turn: Mapped[Int64]

    __table_args__ = (
        CheckConstraint(
            "trim(projection_group) <> '' AND turn >= 0",
            name="ck_projection_signal_limit",
        ),
    )
