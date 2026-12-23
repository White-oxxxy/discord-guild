import asyncio
from dataclasses import dataclass, field, replace
from time import monotonic
from uuid import UUID

import pytest
from sqlalchemy import event
from sqlalchemy.orm import Session

from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.message import InboxSubscription, MessageStatus
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    ObservedMemberProfile,
    ObservedProfileText,
)
from src.infra.db.models.inbox import InboxDeliveryModel
from tests.factories.observations import member_update
from tests.fixtures.member_recovery import MemberRecoveryTrace


def isolated_events(
    first: GuildMemberObservedIntegrationEvent,
    *,
    guilds: int = 3,
) -> list[GuildMemberObservedIntegrationEvent]:
    events = [first]
    for index in range(guilds):
        if index:
            events.append(
                replace(
                    member_update(events[-1]),
                    guild_id=str(11 + index),
                    user_id=str(22 + index),
                    action="add",
                    roles=first.roles,
                    discord_profile=first.discord_profile,
                    member_profile=first.member_profile,
                )
            )

        events.append(
            replace(
                member_update(events[-1]),
                member_profile=ObservedMemberProfile(
                    nickname=ObservedProfileText(value="member-1")
                ),
            )
        )

    return events


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberIsolationTrace:
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    trace: MemberRecoveryTrace = field(default_factory=MemberRecoveryTrace)

    def start(self) -> None:
        if not self.ready.is_set():
            self.trace.origin = monotonic()
            self.ready.set()

    def install(
        self,
        patch: pytest.MonkeyPatch,
        events: list[GuildMemberObservedIntegrationEvent],
        fault: str,
    ) -> None:
        process = SQLAlchemyInboxAdapter._process_delivery
        mark = SQLAlchemyInboxAdapter.mark_as_processed
        labels = {item.event_id: f"{item.guild_id}_{item.action}" for item in events}

        async def pause() -> None:
            self.start()
            await asyncio.sleep(4)
            self.trace.record("released")

        async def hold(
            adapter: SQLAlchemyInboxAdapter, delivery: InboxDeliveryModel | None
        ) -> BaseIntegrationEvent | None:
            if (
                delivery is None
                or delivery.event_id != events[0].event_id
                or self.ready.is_set()
            ):
                return await process(adapter, delivery)

            assert delivery.status == MessageStatus.PENDING
            if fault == "lock":
                await pause()
                return await process(adapter, delivery)

            message = await process(adapter, delivery)
            assert message is not None
            assert delivery.status == MessageStatus.PROCESSING

            await pause()
            return message

        async def observe(
            adapter: SQLAlchemyInboxAdapter,
            event_id: UUID,
            *,
            subscription: InboxSubscription,
        ) -> None:
            await mark(adapter, event_id, subscription=subscription)

            transaction = adapter._session.sync_session.get_transaction()
            assert transaction is not None

            def committed(session: Session) -> None:
                if (
                    session.get_transaction() is transaction
                    and not session.in_nested_transaction()
                ):
                    self.trace.record(labels[event_id])

            event.listen(adapter._session.sync_session, "after_commit", committed)

        if fault in ("lock", "processing"):
            patch.setattr(SQLAlchemyInboxAdapter, "_process_delivery", hold)
        patch.setattr(SQLAlchemyInboxAdapter, "mark_as_processed", observe)

    def report(self, events: list[GuildMemberObservedIntegrationEvent]) -> None:
        self.trace.report()
        for guild in {item.guild_id for item in events}:
            assert (
                self.trace.milestones[f"{guild}_add"]
                < self.trace.milestones[f"{guild}_update"]
            )
