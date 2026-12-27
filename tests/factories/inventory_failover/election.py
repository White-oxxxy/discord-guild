import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from random import uniform
from time import monotonic
from uuid import UUID

from tests.factories.archive_cut.storage import ChangefeedCuts
from tests.factories.inventory_checkpoint import (
    Checkpoint,
    InvalidCheckpoint,
    InventoryOwnershipLost,
    read_checkpoint,
)
from tests.factories.inventory_failover.timing import (
    FailoverSettings,
    Observation,
    observe,
    validate_settings,
)
from tests.factories.inventory_ownership import assign_writer, renew_writer, take_over
from tests.factories.inventory_writer import InventoryWriter


@dataclass(
    slots=True,
    kw_only=True,
)
class InventoryHeartbeat:
    cuts: ChangefeedCuts
    writer_id: UUID
    interval: float
    clock: Callable[[], float]
    renewed_at: float

    async def on_progress(self) -> None:
        if self.clock() - self.renewed_at < self.interval:
            return

        await renew_writer(self.cuts.archive, self.cuts.checkpoint, self.writer_id)
        self.renewed_at = self.clock()


@dataclass(
    slots=True,
    kw_only=True,
)
class InventoryElection:
    cuts: ChangefeedCuts
    settings: FailoverSettings = FailoverSettings()
    clock: Callable[[], float] = monotonic
    _observation: Observation | None = field(default=None, init=False)
    _running: bool = field(default=False, init=False)

    async def activate(self, *, previous: UUID | None) -> InventoryWriter:
        validate_settings(self.settings)
        self._observation = None
        assigned = await assign_writer(
            self.cuts.archive,
            self.cuts.checkpoint,
            previous=previous,
            coordinated=True,
        )
        return self._attach(assigned)

    async def poll(self) -> InventoryWriter | None:
        if self._running:
            return None

        self._running = True
        previous = self._observation
        self._observation = None

        try:
            return await self._poll(previous)
        finally:
            self._running = False

    async def _poll(self, previous: Observation | None) -> InventoryWriter | None:
        validate_settings(self.settings)
        pointer, _ = await read_checkpoint(self.cuts.archive, self.cuts.checkpoint)
        if pointer.format_version != 4:
            raise InvalidCheckpoint("Coordinated inventory required")

        if await self.cuts.pending(pointer.cut) is None:
            return None

        observation = observe(previous, pointer, self.clock(), self.settings)
        if observation.checked_at - observation.since < self.settings.silence_timeout:
            self._observation = observation
            return None

        if self.settings.jitter:
            await asyncio.sleep(uniform(0, self.settings.jitter))

        try:
            if not await self._verify_pending(observation):
                return None

            assigned = await take_over(self.cuts.archive, self.cuts.checkpoint, pointer)
        except InventoryOwnershipLost:
            return None

        return self._attach(assigned)

    async def _verify_pending(self, observation: Observation) -> bool:
        async def check_owner() -> None:
            nonlocal observation
            if self.clock() - observation.checked_at < self.settings.poll_interval:
                return

            current, _ = await read_checkpoint(self.cuts.archive, self.cuts.checkpoint)
            updated = observe(observation, current, self.clock(), self.settings)
            if updated.since != observation.since:
                raise InventoryOwnershipLost("Interrupted writer observation")

            observation = updated

        ready = await self.cuts.latest(
            observation.pointer.cut,
            on_progress=check_owner,
        )
        return ready is not None

    def _attach(self, pointer: Checkpoint) -> InventoryWriter:
        if pointer.writer_id is None:
            raise InvalidCheckpoint("Missing inventory writer")

        heartbeat = InventoryHeartbeat(
            cuts=self.cuts,
            writer_id=pointer.writer_id,
            interval=self.settings.renew_interval,
            clock=self.clock,
            renewed_at=self.clock(),
        )
        return InventoryWriter.from_assignment(
            pointer,
            engine=self.cuts.engine,
            client=self.cuts.archive,
            checkpoint=self.cuts.checkpoint,
            read_cut=partial(self.cuts.next_cut, on_progress=heartbeat.on_progress),
            on_progress=heartbeat.on_progress,
        )
