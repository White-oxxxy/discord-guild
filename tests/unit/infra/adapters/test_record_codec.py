from dataclasses import replace
from unittest.mock import Mock

import pytest
from confluent_kafka import Message

from src.infra.adapters.inbox_outbox.quarantine import KafkaRecord
from src.infra.adapters.message_broker.exception import (
    InvalidKafkaHeadersException,
    InvalidKafkaRecordException,
    UnsupportedKafkaHeadersVersionException,
)
from src.infra.adapters.message_broker.record_codec import KafkaRecordCodec
from tests.factories.quarantine_record import kafka_record


def _encode(message: Message) -> KafkaRecord:
    return KafkaRecordCodec().encode(
        message, cluster_id="cluster", topic_id="generation", consumer_group="guild"
    )


@pytest.mark.parametrize(
    ("key", "value"), [(None, b""), (b"", None), (b"\x00", b"\xff")]
)
def test_record_codec_preserves_raw_fields(
    key: bytes | None, value: bytes | None
) -> None:
    message = Message(
        "observations",
        7,
        2**40,
        key,
        value,
        [("α", b"\xff"), ("x", None), ("α", b""), ("x", b"\x00")],
    )
    record = _encode(message)
    assert record.cluster_id == "cluster"
    assert record.topic_id == "generation"
    assert record.consumer_group == "guild"

    restored = KafkaRecordCodec().decode(record)
    assert restored.topic() == "observations"
    assert restored.partition() == 7
    assert restored.offset() == 2**40
    assert restored.headers() == message.headers()
    assert restored.key() == key
    assert restored.value() == value
    assert _encode(restored) == record


@pytest.mark.parametrize(
    ("headers", "encoded"),
    [
        (None, b"\x01\xc0"),
        ([], b"\x01\x90"),
        ([("x", None), ("x", b"")], bytes.fromhex("01 92 92 a1 78 c0 92 a1 78 c4 00")),
    ],
)
def test_version_one_header_format(
    headers: list[tuple[str, bytes | str | None]] | None, encoded: bytes
) -> None:
    record = _encode(Message("observations", 0, 0, None, b"", headers))
    assert record == replace(kafka_record(), headers=encoded)
    assert KafkaRecordCodec().decode(record).headers() == headers


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"\x01",
        b"\x01\x80",
        b"\x01\x90\x00",
        b"\x01\x91\x91\xa1x",
        b"\x01\x91\x92\xa1x\xc4\x02a",
        b"\x01\x91\x92\xa1\xff\xc0",
        b"\x01\x91\x92\xa1x\xa1a",
    ],
)
def test_corrupt_headers_are_rejected(data: bytes) -> None:
    with pytest.raises(InvalidKafkaHeadersException):
        KafkaRecordCodec().decode(replace(kafka_record(), headers=data))


def test_unknown_version_is_not_decoded_as_version_one() -> None:
    with pytest.raises(UnsupportedKafkaHeadersVersionException):
        KafkaRecordCodec().decode(replace(kafka_record(), headers=b"\x02\x90"))


@pytest.mark.parametrize(
    "message",
    [
        Message("topic", 0, 0, headers={"x": b"private"}),
        Message("topic", 0, 0, headers=[("x", "private")]),
    ],
)
def test_codec_rejects_transformed_headers(message: Message) -> None:
    with pytest.raises(InvalidKafkaHeadersException) as error:
        _encode(message)

    assert "private" not in str(error.value)


def test_missing_record_coordinates_are_rejected() -> None:
    with pytest.raises(InvalidKafkaRecordException):
        _encode(Message())


@pytest.mark.parametrize(("key", "body"), [("converted", b""), (None, "converted")])
def test_codec_rejects_deserialized_records(key: object, body: object) -> None:
    message = Mock(spec=Message, wraps=Message("topic", 0, 0))
    message.key.return_value = key
    message.value.return_value = body

    with pytest.raises(InvalidKafkaRecordException):
        _encode(message)
