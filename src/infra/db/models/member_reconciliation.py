from uuid import UUID

from sqlalchemy import ForeignKey, Index
from sqlalchemy.orm import Mapped, mapped_column

from src.infra.db.models.base import BaseModel


class MemberReconciliationDependencyModel(BaseModel):
    __tablename__ = "member_reconciliation_dependencies"

    result_event_id: Mapped[UUID] = mapped_column(
        ForeignKey("domain_events.event_id"),
        primary_key=True,
    )
    guild_id: Mapped[str]
    user_id: Mapped[str]
    membership_id: Mapped[UUID]
    decision_id: Mapped[UUID]
    time_event_id: Mapped[UUID] = mapped_column(ForeignKey("domain_events.event_id"))

    __table_args__ = (
        Index(
            "ix_member_reconciliation_dependencies_member",
            "guild_id",
            "user_id",
            "membership_id",
        ),
    )


class MemberOpenReconciliationModel(BaseModel):
    __tablename__ = "member_open_reconciliations"

    guild_id: Mapped[str] = mapped_column(primary_key=True)
    decision_id: Mapped[UUID] = mapped_column(primary_key=True)
    user_id: Mapped[str]
    membership_id: Mapped[UUID]
    opening_event_id: Mapped[UUID] = mapped_column(ForeignKey("domain_events.event_id"))

    __table_args__ = (
        Index(
            "ix_member_open_reconciliations_member",
            "guild_id",
            "user_id",
            "membership_id",
        ),
    )
