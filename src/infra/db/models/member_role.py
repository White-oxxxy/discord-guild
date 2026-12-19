from uuid import UUID

from sqlalchemy import ForeignKey
from sqlalchemy.orm import Mapped, mapped_column

from src.infra.db.models.base import BaseModel


class ActiveMemberRoleModel(BaseModel):
    __tablename__ = "active_member_roles"

    guild_id: Mapped[str] = mapped_column(primary_key=True)
    role_id: Mapped[str] = mapped_column(primary_key=True)
    aggregate_id: Mapped[UUID] = mapped_column(
        ForeignKey("aggregate_streams.aggregate_id"),
        primary_key=True,
    )
