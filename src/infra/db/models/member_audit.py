from uuid import UUID

from sqlalchemy import ForeignKey, Index
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from src.infra.db.models.base import BaseModel


class MemberAuditEvidenceModel(BaseModel):
    __tablename__ = "member_audit_evidence"

    aggregate_id: Mapped[UUID] = mapped_column(
        ForeignKey("aggregate_streams.aggregate_id"),
        primary_key=True,
    )
    guild_id: Mapped[str]
    user_id: Mapped[str]
    membership_id: Mapped[UUID | None]
    fact_ids: Mapped[list[str]] = mapped_column(JSONB)

    __table_args__ = (Index("ix_member_audit_evidence_member", "guild_id", "user_id"),)
