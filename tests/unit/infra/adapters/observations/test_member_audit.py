from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from dishka import AsyncContainer

from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member_audit.observe_guild_member_audit.handler import (
    ObserveGuildMemberAuditCommandHandler,
)
from src.domain.event_store.base import EventStore
from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageRejectedException,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberAuditObservedIntegrationEvent,
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.observations.member_audit.factory import (
    MemberAuditCommandFactory,
)
from src.infra.adapters.observations.member_audit.handler import (
    MemberAuditObservedHandler,
)


async def test_invalid_audit_rejected_before_loading_history(
    container: AsyncContainer,
    member_audit: GuildMemberAuditObservedIntegrationEvent,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    store = AsyncMock(spec=EventStore)
    handler = MemberAuditObservedHandler(
        _factory=await container.get(MemberAuditCommandFactory),
        _observe=ObserveGuildMemberAuditCommandHandler(
            _observations=MemberObservationFactory(), _event_store=store
        ),
    )

    for event in (
        member_observed,
        replace(member_audit, event_version=2),
        replace(member_audit, aggregate_id=str(uuid4())),
        replace(member_audit, source="gateway"),
        replace(member_audit, sync_id=uuid4()),
        replace(member_audit, source_key="12:55"),
        replace(member_audit, user_id="0"),
        replace(member_audit, audit_entry_id="0", source_key="11:0"),
        replace(
            member_audit,
            audit_created_at=member_audit.observed_at + timedelta(seconds=1),
        ),
        replace(
            member_audit, audit_created_at=member_audit.observed_at.replace(tzinfo=None)
        ),
        replace(member_audit, action="kick"),
        replace(member_audit, added_role_ids=(), removed_role_ids=()),
        replace(member_audit, added_role_ids=("44",)),
        replace(member_audit, added_role_ids=("66", "66")),
        replace(member_audit, removed_role_ids=("0",)),
    ):
        with pytest.raises(InboxMessageRejectedException) as error:
            await handler.handle(event)

        assert error.value.event_id == event.event_id

    store.get_or_create_stream.assert_not_awaited()
    store.save.assert_not_awaited()
