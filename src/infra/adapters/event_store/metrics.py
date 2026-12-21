from collections import Counter
from dataclasses import dataclass, field
from typing import Literal

from src.infra.db.models.member_reassessment import ReassessmentJobStatus

type ReviewQueue = Literal["reassessment", "reevaluation"]


@dataclass(
    slots=True,
    kw_only=True,
)
class QueueMetrics:
    processing_failures: int = 0
    resolution_failures: int = 0
    optimistic_retries: int = 0
    signals_received: int = 0
    signals_skipped: Counter[str] = field(default_factory=Counter)
    last_signal_age_seconds: float | None = None
    last_successful_poll_timestamp: float | None = None
    polls_without_job: int = 0
    outcomes: Counter[ReassessmentJobStatus] = field(default_factory=Counter)


@dataclass(
    slots=True,
    kw_only=True,
)
class ReviewMetrics:
    queues: dict[ReviewQueue, QueueMetrics] = field(
        init=False,
        default_factory=lambda: {
            "reassessment": QueueMetrics(),
            "reevaluation": QueueMetrics(),
        },
    )
