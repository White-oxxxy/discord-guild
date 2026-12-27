import tomllib
from dataclasses import fields, replace
from hashlib import sha256
from pathlib import Path

import pytest

from src.infra.adapters.inbox_outbox.convertors.contracts import (
    create_integration_event_type_map,
)
from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.convertor import (
    IntegrationEventConvertor,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
    ObservedMemberProfile,
    ObservedProfileText,
)
from src.infra.adapters.message_broker.protobuf import convertor
from src.infra.adapters.message_broker.protobuf.convertor import ProtobufEventConvertor
from src.infra.adapters.message_broker.routing import (
    KafkaEventRouter,
    KafkaRoutingError,
)


def test_pinned_contracts() -> None:
    root = Path(convertor.__file__).parent
    manifest = tomllib.loads((root / "events.lock").read_text())
    assert manifest["version"] == "1.10.0"
    assert sha256((root / "events.pb").read_bytes()).hexdigest() == manifest["sha256"]
    contracts = create_integration_event_type_map()

    for contract in contracts.values():
        defaults = {item.name: item.default for item in fields(contract)}
        version = defaults["event_version"]
        assert isinstance(version, int)
        descriptor = ProtobufEventConvertor.message_type(contract, version).DESCRIPTOR
        assert set(defaults) == set(descriptor.fields_by_name)

        identity = manifest["events"][f"v{version}"][contract.__name__]
        assert all(defaults[key] == value for key, value in identity.items())
        assert contracts.can_publish(contract) == (
            identity["source_context"] == "GuildDirectory"
        )
        assert (
            sum(
                contract.__name__ in route["events"]
                for route in manifest["topics"].values()
            )
            == 1
        )


@pytest.mark.parametrize(
    "fixture",
    [
        "member_observed",
        "member_audit",
        "role_observed",
        "directory_sync",
        "coverage_changed",
        "member_snapshot",
        "audit_departure",
    ],
)
def test_round_trip(request: pytest.FixtureRequest, fixture: str) -> None:
    event: BaseIntegrationEvent = request.getfixturevalue(fixture)
    message = ProtobufEventConvertor.to_message(event)
    payload = ProtobufEventConvertor.to_dict(message)

    assert IntegrationEventConvertor.from_dict(payload, type(event)) == event


@pytest.mark.parametrize("value", [None, "", "name"])
def test_profile_presence(
    member_observed: GuildMemberObservedIntegrationEvent, value: str | None
) -> None:
    event = replace(
        member_observed,
        member_profile=ObservedMemberProfile(nickname=ObservedProfileText(value=value)),
    )
    data = ProtobufEventConvertor.to_dict(ProtobufEventConvertor.to_message(event))

    assert data["member_profile"] == {"nickname": {"value": value}}
    assert IntegrationEventConvertor.from_dict(data, type(event)) == event


def test_member_route_covers_entire_sync_and_history() -> None:
    router = KafkaEventRouter()

    assert set(router.event_types("discord.guilddirectory.members.v1")) == {
        "guild.history.coverage_changed",
        "guild.member.snapshot",
        "guild.member_role.recorded",
        "guild.member_sync.started",
        "guild.member_sync.completed",
        "guild.member_sync.failed",
        "guild.membership.ended",
        "guild.membership.recorded",
    }

    with pytest.raises(KafkaRoutingError):
        router.event_types("discord.guilddirectory.unknown.v1")


def test_routing(member_observed: GuildMemberObservedIntegrationEvent) -> None:
    router = KafkaEventRouter()
    assert router.route(member_observed) == ("discord.collector.directory.v1", "11")

    with pytest.raises(KafkaRoutingError):
        router.route(replace(member_observed, guild_id="11:22"))

    with pytest.raises(KafkaRoutingError):
        router.route(replace(member_observed, event_version=2))
