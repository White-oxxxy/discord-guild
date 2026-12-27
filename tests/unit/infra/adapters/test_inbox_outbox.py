import json
from dataclasses import replace
from typing import Literal
from uuid import UUID, uuid4

import pytest

from src.domain.event.member import GuildMemberJoinedDomainEvent
from src.infra.adapters.inbox_outbox.exception.integration import (
    IntegrationEventConversionException,
    IntegrationEventNotRegisteredException,
)
from src.infra.adapters.inbox_outbox.mappers import InboxEventMapper, OutboxEventMapper
from src.infra.adapters.inbox_outbox.message import InboxSubscription
from src.infra.adapters.inbox_outbox.subscriptions import InboxSubscriptionPolicy
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    ObservedMemberRoles,
)
from src.infra.adapters.message_broker.integration_events.guild_member import (
    GuildMembershipEndedIntegrationEvent,
    GuildMemberSnapshotIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
    GuildHistoryCoverageChangedIntegrationEvent,
)
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.convertors.outbox import OutboxMessageModelConvertor
from tests.factories.events import make_event


@pytest.mark.parametrize(
    "roles",
    [None, ObservedMemberRoles(role_ids=()), ObservedMemberRoles(role_ids=("33",))],
)
def test_inbox_round_trip(
    incoming: InboxEventMapper,
    member_observed: GuildMemberObservedIntegrationEvent,
    roles: ObservedMemberRoles | None,
) -> None:
    event = replace(member_observed, roles=roles)
    message = incoming.to_message(event, subscription=InboxSubscription.COMMAND)
    model = InboxMessageModelConvertor.to_orm(message)
    model.payload = json.loads(json.dumps(model.payload))

    assert model.event_created_at == event.accurate_at
    assert "subscription" not in model.payload
    assert "event_id" not in model.payload
    delivery = InboxMessageModelConvertor.to_delivery(message)
    delivery.message = model
    assert (
        incoming.to_event(InboxMessageModelConvertor.from_delivery(delivery)) == event
    )


def test_departure_sources(
    outgoing: OutboxEventMapper,
    audit_departure: GuildMembershipEndedIntegrationEvent,
) -> None:
    for event in (
        audit_departure,
        replace(audit_departure, end_reason="gateway"),
        replace(audit_departure, end_reason="reconciliation", sync_id=uuid4()),
    ):
        message = outgoing.to_message(event)
        assert outgoing.to_event(message) == event


def test_invalid_departure_sources(
    outgoing: OutboxEventMapper,
    audit_departure: GuildMembershipEndedIntegrationEvent,
) -> None:
    for event in (
        replace(audit_departure, end_reason="reconciliation"),
        replace(audit_departure, end_reason="reconciliation", sync_id=UUID(int=0)),
        replace(audit_departure, end_reason="gateway", sync_id=uuid4()),
        replace(audit_departure, sync_id=uuid4()),
        replace(audit_departure, left_at=audit_departure.end_observed_at),
    ):
        with pytest.raises(IntegrationEventConversionException):
            outgoing.to_message(event)


def test_stored_departure_without_sync_is_not_inferred_as_audit(
    outgoing: OutboxEventMapper,
    audit_departure: GuildMembershipEndedIntegrationEvent,
) -> None:
    message = outgoing.to_message(audit_departure)
    message.payload["end_reason"] = "reconciliation"
    message.payload.pop("sync_id", None)

    with pytest.raises(IntegrationEventConversionException):
        outgoing.to_event(message)


def test_outbox_round_trip(
    outgoing: OutboxEventMapper,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    message = outgoing.to_message(member_snapshot)
    model = OutboxMessageModelConvertor.to_orm(message)
    model.payload = json.loads(json.dumps(model.payload))

    assert model.event_created_at == member_snapshot.accurate_at
    assert "aggregate_version" not in model.payload
    assert (
        outgoing.to_event(OutboxMessageModelConvertor.from_orm(model))
        == member_snapshot
    )


def test_queue_ownership(
    incoming: InboxEventMapper,
    outgoing: OutboxEventMapper,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    with pytest.raises(IntegrationEventNotRegisteredException):
        outgoing.to_message(member_observed)

    with pytest.raises(IntegrationEventNotRegisteredException):
        incoming.to_message(member_snapshot, subscription=InboxSubscription.COMMAND)

    with pytest.raises(IntegrationEventNotRegisteredException):
        outgoing.to_message(make_event(GuildMemberJoinedDomainEvent))


def test_corrupt_message(
    incoming: InboxEventMapper,
    outgoing: OutboxEventMapper,
    member_observed: GuildMemberObservedIntegrationEvent,
    member_snapshot: GuildMemberSnapshotIntegrationEvent,
) -> None:
    received = incoming.to_message(
        member_observed, subscription=InboxSubscription.COMMAND
    )
    sent = outgoing.to_message(member_snapshot)

    with pytest.raises(IntegrationEventNotRegisteredException):
        incoming.to_event(replace(received, event_version=2))

    with pytest.raises(IntegrationEventNotRegisteredException):
        outgoing.to_event(
            replace(
                sent,
                event_type=received.event_type,
                source_context=received.source_context,
            )
        )

    received.payload["event_id"] = "spoofed"

    with pytest.raises(IntegrationEventConversionException):
        incoming.to_event(received)

    del sent.payload["user_id"]

    with pytest.raises(IntegrationEventConversionException):
        outgoing.to_event(sent)


def test_coverage_direction_and_validation(
    incoming: InboxEventMapper,
    outgoing: OutboxEventMapper,
    member_observed: GuildMemberObservedIntegrationEvent,
) -> None:
    event = CollectionCoverageChangedIntegrationEvent(
        aggregate_id="11:membership",
        aggregate_version=1,
        guild_id="11",
        activity_family="membership",
        stream_position=0,
        tracking_started_at=member_observed.observed_at,
        checked_through_at=member_observed.observed_at,
    )
    coverage = GuildHistoryCoverageChangedIntegrationEvent(
        aggregate_id=event.aggregate_id,
        aggregate_version=1,
        guild_id=event.guild_id,
        activity_family=event.activity_family,
        stream_position=0,
        tracking_started_at=event.tracking_started_at,
        checked_through_at=event.checked_through_at,
    )
    message = incoming.to_message(event, subscription=InboxSubscription.COMMAND)
    outgoing_message = outgoing.to_message(coverage)

    assert incoming.to_event(message) == event
    assert outgoing.to_event(outgoing_message) == coverage

    outgoing_message.payload["stream_position"] = -1

    with pytest.raises(IntegrationEventConversionException):
        outgoing.to_event(outgoing_message)


def test_coverage_mapper_rejects_mixed_timestamps(
    incoming: InboxEventMapper,
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    gap = coverage_changed.gap
    assert gap is not None
    naive = gap.opened_at.replace(tzinfo=None)
    interval = replace(gap.remaining[0], end_at=naive)

    for event in (
        replace(coverage_changed, checked_through_at=naive),
        replace(coverage_changed, gap=replace(gap, resumed_at=naive)),
        replace(coverage_changed, gap=replace(gap, remaining=(interval,))),
    ):
        with pytest.raises(IntegrationEventConversionException):
            incoming.to_message(event, subscription=InboxSubscription.COMMAND)


@pytest.mark.parametrize("action", ["add", "update", "snapshot", "remove"])
def test_evidence_subscription_targets_only_join_observations(
    member_observed: GuildMemberObservedIntegrationEvent,
    action: Literal["add", "update", "snapshot", "remove"],
) -> None:
    command = InboxSubscription.COMMAND
    projection = InboxSubscription.PROJECTION
    evidence = InboxSubscription.EVIDENCE
    subscriptions = InboxSubscriptionPolicy.subscriptions
    event = replace(
        member_observed, action=action, joined_at=member_observed.observed_at
    )

    assert subscriptions(event, command) == (
        (command,) if action == "remove" else (command, evidence)
    )
    assert subscriptions(replace(event, joined_at=None), command) == (command,)
    assert subscriptions(event, projection) == (projection,)
    assert subscriptions(event, evidence) == (evidence,)
