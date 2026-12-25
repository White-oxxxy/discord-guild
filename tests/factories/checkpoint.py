from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace

from dishka import AsyncContainer
from sqlalchemy import Table, text
from sqlalchemy.ext.asyncio import AsyncSession

from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.quarantine import Quarantine
from src.infra.adapters.inbox_outbox.quarantine import (
    BarrierScope,
    KafkaRecord,
    ProcessingBarrier,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.transactional_manager.retry import TransactionRetry
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from tests.factories.inbox_batch import BatchInbox
from tests.factories.observations import member_update


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Position:
    offset: int
    epoch: int


class StalePositionError(Exception):
    pass


def batch(
    source: GuildMemberObservedIntegrationEvent, start: int, size: int
) -> list[GuildMemberObservedIntegrationEvent]:
    return [
        replace(
            member_update(source),
            stream_position=index,
            source_key=f"session-1:{index}",
        )
        for index in range(start, start + size)
    ]


@dataclass(
    slots=True,
    kw_only=True,
)
class CheckpointWriter:
    app: AsyncContainer
    fenced: bool
    retries: int = 0
    bulk: bool = False
    delivery_table: Table | None = None

    async def read(self, session: AsyncSession) -> Position:
        row = (
            await session.execute(
                text(
                    "SELECT next_offset, ownership_epoch FROM checkpoint_probe WHERE partition_id = 0"
                )
            )
        ).one()

        return Position(offset=row.next_offset, epoch=row.ownership_epoch)

    async def acquire(self) -> Position:
        async with self.app() as scope:
            session = await scope.get(AsyncSession)
            async with session.begin():
                previous = await self.read(session)

            if not self.fenced:
                return previous

            async with session.begin():
                row = (
                    await session.execute(
                        text("""
                        UPDATE checkpoint_probe
                        SET ownership_epoch = ownership_epoch + 1
                        WHERE partition_id = 0 AND ownership_epoch = :epoch
                        RETURNING next_offset, ownership_epoch
                    """),
                        {"epoch": previous.epoch},
                    )
                ).one_or_none()

                if row is None:
                    raise StalePositionError()

                return Position(offset=row.next_offset, epoch=row.ownership_epoch)

    async def store(
        self,
        expected: Position,
        events: list[GuildMemberObservedIntegrationEvent],
        *,
        blocked: KafkaRecord | None = None,
        after_read: Callable[[], Awaitable[None]] | None = None,
    ) -> Position:
        attempts = 0
        target = replace(expected, offset=expected.offset + len(events))
        if blocked is not None:
            assert self.bulk and self.fenced
            assert blocked.offset == target.offset

        condition = " AND ownership_epoch = :epoch" if self.fenced else ""
        statement = text(
            """
            UPDATE checkpoint_probe
            SET next_offset = :target
            WHERE partition_id = 0 AND next_offset = :expected
        """
            + condition
            + " RETURNING next_offset"
        )

        async def attempt() -> Position:
            nonlocal attempts

            attempts += 1
            if attempts > 1:
                self.retries += 1

            async with self.app() as scope:
                session = await scope.get(AsyncSession)

                async with session.begin():
                    if after_read is not None and attempts == 1:
                        assert await self.read(session) == expected
                        await after_read()

                    if self.bulk and events:
                        adapter = BatchInbox(
                            session=session,
                            delivery_table=self.delivery_table,
                            mapper=await scope.get(InboxEventMapper),
                            convertor=await scope.get(InboxMessageModelConvertor),
                        )
                        await adapter.add(events)
                    elif events:
                        inbox = await scope.get(Inbox)

                        for item in events:
                            await inbox.add(
                                item, subscription=InboxSubscription.COMMAND
                            )

                    if blocked is not None:
                        quarantine = await scope.get(Quarantine)
                        await quarantine.register(
                            blocked,
                            error_code="inbox_message_conflict",
                            barriers=(ProcessingBarrier(scope=BarrierScope.PARTITION),),
                        )

                    updated = await session.scalar(
                        statement,
                        {
                            "target": target.offset,
                            "expected": expected.offset,
                            "epoch": expected.epoch,
                        },
                    )

                    if updated is None:
                        raise StalePositionError()

            return target

        return await TransactionRetry().run(attempt)
