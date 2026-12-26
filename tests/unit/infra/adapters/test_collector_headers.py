from dataclasses import replace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest
from confluent_kafka import Message

from src.infra.adapters.inbox_outbox.convertors.contracts import (
    create_integration_event_type_map,
)
from src.infra.adapters.inbox_outbox.exception.integration import (
    IntegrationEventNotRegisteredException,
)
from src.infra.adapters.message_broker.exception import (
    InvalidKafkaHeadersException,
    InvalidKafkaRecordException,
)
from src.infra.adapters.message_broker.headers import (
    CollectorHeaders,
    CollectorHeadersValidator,
)
from src.infra.adapters.message_broker.integration_events.directory_observation import (
    GuildMemberObservedIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.history_coverage import (
    CollectionCoverageChangedIntegrationEvent,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from src.infra.adapters.message_broker.record_decoder import CollectorRecordDecoder
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.adapters.message_broker.schema_registry import SchemaRegistryCodec

_HEADERS = {
    "source_context": b"Collector",
    "event_type": b"guild.member.observed",
    "event_version": b"1",
    "event_id": b"019c8793-d106-740f-8a99-6ab7f5254d09",
}


def test_additional_headers_allow_repeated_binary_values() -> None:
    message = Message(headers=[("trace", b"\xff"), *_HEADERS.items(), ("trace", None)])

    assert CollectorHeadersValidator.validate(message) == CollectorHeaders(
        event_id=UUID(_HEADERS["event_id"].decode()),
        event_version=1,
        event_type="guild.member.observed",
        source_context="Collector",
    )


@pytest.mark.parametrize("name", _HEADERS)
@pytest.mark.parametrize(
    "mode", ["missing", "null", "empty", "binary", "duplicate", "duplicate_null"]
)
def test_invalid_required_headers_rejected_before_and_after_storage(
    name: str, mode: str
) -> None:
    fields: list[tuple[str, bytes | str | None]] = [
        (key, value) for key, value in _HEADERS.items() if key != name
    ]
    match mode:
        case "null":
            fields.append((name, None))
        case "empty":
            fields.append((name, b""))
        case "binary":
            fields.append((name, b"\xff"))
        case "duplicate":
            fields.extend([(name, _HEADERS[name])] * 2)
        case "duplicate_null":
            fields.extend([(name, None), (name, _HEADERS[name])])

    original = Message("topic", 0, 0, b"key", b"body", fields)
    codec = KafkaRecordCodec()
    stored = codec.encode(
        original, cluster_id="cluster", topic_id="generation", consumer_group="group"
    )

    for message in (original, codec.decode(stored)):
        with pytest.raises(InvalidKafkaHeadersException):
            CollectorHeadersValidator.validate(message)


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("event_type", b" "),
        ("source_context", b"Guild"),
        ("event_id", b"invalid"),
        ("event_id", _HEADERS["event_id"].upper()),
        ("event_version", b"01"),
        ("event_version", b"2"),
    ],
)
async def test_invalid_headers_skip_schema_registry(name: str, value: bytes) -> None:
    registry = AsyncMock(spec=SchemaRegistryCodec)
    decoder = CollectorRecordDecoder(
        _contracts=create_integration_event_type_map(),
        _router=KafkaEventRouter(),
        _codec=registry,
        _headers=CollectorHeadersValidator(),
        _routes=Mock(),
    )
    fields = {**_HEADERS, name: value}
    message = Message("topic", 0, 0, b"key", b"body", list(fields.items()))

    with pytest.raises(InvalidKafkaHeadersException):
        await decoder.decode(message)

    registry.decode.assert_not_awaited()


async def test_unknown_contract_does_not_expose_raw_header() -> None:
    registry = AsyncMock(spec=SchemaRegistryCodec)
    decoder = CollectorRecordDecoder(
        _contracts=create_integration_event_type_map(),
        _router=KafkaEventRouter(),
        _codec=registry,
        _headers=CollectorHeadersValidator(),
        _routes=Mock(),
    )
    fields = {**_HEADERS, "event_type": b"private"}
    message = Message("topic", 0, 0, b"key", b"body", list(fields.items()))

    with pytest.raises(IntegrationEventNotRegisteredException) as error:
        await decoder.decode(message)

    assert "private" not in error.value.message
    registry.decode.assert_not_awaited()


@pytest.mark.parametrize(
    "guild,position",
    [("invalid", 1), ("11", 0), ("11", -1), ("11", 2**64), ("11", True)],
)
async def test_unverified_directory_boundary_cannot_select_a_guild(
    member_observed: GuildMemberObservedIntegrationEvent, guild: str, position: int
) -> None:
    event = replace(
        member_observed,
        event_id=UUID(_HEADERS["event_id"].decode()),
        guild_id=guild,
        stream_position=position,
    )
    registry = AsyncMock(spec=SchemaRegistryCodec)
    registry.decode.return_value = event
    router = Mock(spec=KafkaEventRouter)
    decoder = CollectorRecordDecoder(
        _contracts=create_integration_event_type_map(),
        _router=router,
        _codec=registry,
        _headers=CollectorHeadersValidator(),
        _routes=Mock(),
    )
    message = Message("topic", 0, 0, b"key", b"body", list(_HEADERS.items()))

    with pytest.raises(InvalidKafkaRecordException):
        await decoder.decode(message)

    router.route.assert_not_called()


async def test_zero_coverage_checkpoint_does_not_require_a_directory_position(
    coverage_changed: CollectionCoverageChangedIntegrationEvent,
) -> None:
    router = KafkaEventRouter()
    topic, key = router.route(coverage_changed)
    routes = Mock()
    routes.logical.return_value = topic
    registry = AsyncMock(spec=SchemaRegistryCodec)
    registry.decode.return_value = coverage_changed
    decoder = CollectorRecordDecoder(
        _contracts=create_integration_event_type_map(),
        _router=router,
        _codec=registry,
        _headers=CollectorHeadersValidator(),
        _routes=routes,
    )
    headers = {
        **_HEADERS,
        "event_type": coverage_changed.event_type.encode(),
        "event_id": str(coverage_changed.event_id).encode(),
    }
    message = Message(topic, 0, 0, key.encode(), b"body", list(headers.items()))

    assert coverage_changed.stream_position == 0
    assert await decoder.decode(message) == coverage_changed
