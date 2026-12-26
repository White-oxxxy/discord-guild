from dataclasses import dataclass

from src.infra.adapters.inbox_outbox.exception.quarantine import QuarantineException


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class BarrierReviewDeniedException(QuarantineException):
    @property
    def message(self) -> str:
        return "Inbox barrier review is not authorized"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class InvalidBarrierReviewException(QuarantineException):
    @property
    def message(self) -> str:
        return "Inbox barrier is not eligible for confirmation"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class StaleBarrierReviewException(QuarantineException):
    @property
    def message(self) -> str:
        return "Inbox barrier or its confirmation data changed"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class BarrierResolutionConflictException(QuarantineException):
    @property
    def message(self) -> str:
        return "Inbox barrier resolution conflicts with an earlier decision"


@dataclass(
    frozen=True,
    slots=True,
    eq=False,
)
class BarrierReviewAccessUnavailableException(QuarantineException):
    @property
    def message(self) -> str:
        return "Inbox barrier authorization is unavailable"
