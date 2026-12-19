import datetime
from typing import Annotated

from sqlalchemy import BigInteger, DateTime, sql
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
)

Timestamp = Annotated[datetime.datetime, mapped_column(DateTime(timezone=True))]
Int64 = Annotated[int, mapped_column(BigInteger)]


class BaseModel(DeclarativeBase): ...


class TimedBaseModel(BaseModel):
    __abstract__ = True

    created_at: Mapped[datetime.datetime] = mapped_column(
        nullable=False,
        server_default=sql.func.now(),
    )
    updated_at: Mapped[datetime.datetime] = mapped_column(
        nullable=False,
        server_default=sql.func.now(),
        onupdate=sql.func.now(),
    )
