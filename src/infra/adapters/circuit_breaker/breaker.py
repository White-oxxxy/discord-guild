from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from random import uniform
from time import monotonic

from src.infra.adapters.circuit_breaker.settings import CircuitBreakerSettings
from src.infra.adapters.circuit_breaker.state import CircuitState


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CircuitBreakerSkipped:
    retry_after_seconds: float


@dataclass(
    slots=True,
    kw_only=True,
    eq=False,
)
class CircuitBreaker:
    settings: CircuitBreakerSettings
    is_unavailable: Callable[[Exception], bool]

    _state: CircuitState = field(default=CircuitState.CLOSED, init=False)
    _generation: int = field(default=0, init=False)
    _probes: int = field(default=0, init=False)
    _failures: int = field(default=0, init=False)
    _delay: int | None = field(default=None, init=False)
    _retry_at: float = field(default=0.0, init=False)

    @property
    def state(self) -> CircuitState:
        return self._state

    @property
    def openings(self) -> int:
        return self._generation

    @property
    def probes(self) -> int:
        return self._probes

    async def run[T](
        self, operation: Callable[[], Awaitable[T]]
    ) -> T | CircuitBreakerSkipped:
        if self._state is CircuitState.HALF_OPEN:
            return CircuitBreakerSkipped(
                retry_after_seconds=self.settings.initial_delay_seconds,
            )

        if self._state is CircuitState.OPEN:
            remaining = self._retry_at - monotonic()

            if remaining > 0:
                return CircuitBreakerSkipped(retry_after_seconds=remaining)

            self._state = CircuitState.HALF_OPEN
            self._probes += 1

        generation = self._generation

        try:
            result = await operation()

        except Exception as error:
            if generation == self._generation and self.is_unavailable(error):
                self._failures += 1

                if self._failures >= self.settings.failure_threshold:
                    self._open()

            raise

        else:
            if generation == self._generation:
                self._failures = 0
                self._delay = None
                self._state = CircuitState.CLOSED

            return result

        finally:
            if generation == self._generation and self._state is CircuitState.HALF_OPEN:
                self._retry_at = monotonic() + self.settings.initial_delay_seconds
                self._state = CircuitState.OPEN

    def _open(self) -> None:
        settings = self.settings
        base_delay = self._delay or settings.initial_delay_seconds
        jitter = base_delay * settings.jitter_ratio
        delay = uniform(
            base_delay - jitter, min(base_delay + jitter, settings.max_delay_seconds)
        )

        self._retry_at = monotonic() + delay
        self._delay = min(
            base_delay * settings.backoff_multiplier, settings.max_delay_seconds
        )
        self._generation += 1
        self._state = CircuitState.OPEN
