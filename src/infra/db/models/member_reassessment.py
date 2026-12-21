from enum import StrEnum
from uuid import UUID

from sqlalchemy import CheckConstraint, Enum, ForeignKey, Index, func
from sqlalchemy.orm import Mapped, mapped_column

from src.infra.db.models.base import BaseModel, Int64, Timestamp


class ReassessmentJobStatus(StrEnum):
    PENDING = "pending"
    COMPLETED = "completed"
    MANUAL = "manual"
    FAILED = "failed"


class MemberReviewJob:
    trigger_event_id: Mapped[UUID] = mapped_column(
        ForeignKey("domain_events.event_id"),
        primary_key=True,
    )
    attempts: Mapped[Int64] = mapped_column(server_default="0")
    next_attempt_at: Mapped[Timestamp] = mapped_column(server_default=func.now())
    last_error_code: Mapped[str | None]
    created_at: Mapped[Timestamp] = mapped_column(server_default=func.now())


def _status(constraint: str) -> Mapped[ReassessmentJobStatus]:
    return mapped_column(
        Enum(
            ReassessmentJobStatus,
            values_callable=lambda statuses: [status.value for status in statuses],
            native_enum=False,
            create_constraint=True,
            name=constraint,
        ),
        server_default=ReassessmentJobStatus.PENDING.value,
    )


class MemberReassessmentJobModel(MemberReviewJob, BaseModel):
    __tablename__ = "member_reassessment_jobs"

    result_event_id: Mapped[UUID] = mapped_column(
        ForeignKey("domain_events.event_id"),
        primary_key=True,
    )
    status: Mapped[ReassessmentJobStatus] = _status("ck_member_reassessment_job_status")

    __table_args__ = (
        CheckConstraint("attempts >= 0"),
        Index("ix_member_reassessment_jobs_ready", "status", "next_attempt_at"),
    )


class MemberReevaluationJobModel(MemberReviewJob, BaseModel):
    __tablename__ = "member_reevaluation_jobs"

    opening_event_id: Mapped[UUID] = mapped_column(
        ForeignKey("domain_events.event_id"),
        primary_key=True,
    )
    status: Mapped[ReassessmentJobStatus] = _status("ck_member_reevaluation_job_status")

    __table_args__ = (
        CheckConstraint("attempts >= 0"),
        Index("ix_member_reevaluation_jobs_ready", "status", "next_attempt_at"),
    )
