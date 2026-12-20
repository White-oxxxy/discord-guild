from decimal import Decimal

from sqlalchemy import CheckConstraint, Numeric
from sqlalchemy.orm import Mapped, mapped_column

from src.infra.db.models.base import BaseModel


class HistoryPositionModel(BaseModel):
    __tablename__ = "history_positions"

    guild_id: Mapped[str] = mapped_column(primary_key=True)
    last_position: Mapped[Decimal] = mapped_column(Numeric(20, 0))

    __table_args__ = (
        CheckConstraint("last_position BETWEEN 1 AND 18446744073709551615"),
    )
