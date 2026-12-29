from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient
from discord_python_common.kafka import topic_id_from_bits

from tests.factories import kafka


@pytest.mark.parametrize(
    "code",
    [KafkaError.LEADER_NOT_AVAILABLE, KafkaError.NOT_LEADER_FOR_PARTITION],
)
def test_topic_readiness_waits_for_every_partition(
    code: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(kafka, "sleep", Mock())
    admin = Mock(spec=AdminClient)
    description = Mock()
    description.topic_id.get_most_significant_bits.return_value = 1
    description.topic_id.get_least_significant_bits.return_value = 2
    topic = Mock()
    topic.result.side_effect = [
        KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)),
        description,
        description,
    ]
    admin.describe_topics.return_value = {"events": topic}

    starts = {TopicPartition("events", index): Mock() for index in range(2)}
    starts[TopicPartition("events", 0)].result.return_value.offset = 0
    starts[TopicPartition("events", 1)].result.side_effect = [
        KafkaException(KafkaError(code)),
        Mock(offset=1),
    ]
    admin.list_offsets.return_value = starts

    identities = kafka.ready_topic_ids(admin, ["events"], 2)

    assert identities == {"events": topic_id_from_bits(1, 2)}
    assert admin.describe_topics.call_count == 3
    assert admin.list_offsets.call_count == 2
    assert set(admin.list_offsets.call_args.args[0]) == set(starts)
    assert all(start.result.call_count == 2 for start in starts.values())


def test_topic_readiness_propagates_authorization_errors() -> None:
    admin = Mock(spec=AdminClient)
    error = KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
    admin.describe_topics.side_effect = error

    with pytest.raises(KafkaException) as raised:
        kafka.ready_topic_ids(admin, ["events"], 1)

    assert raised.value is error
    admin.describe_topics.assert_called_once()
    admin.list_offsets.assert_not_called()


def test_topic_readiness_shares_one_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    admin = Mock(spec=AdminClient)
    admin.describe_topics.side_effect = KafkaException(
        KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)
    )
    clock = Mock(side_effect=[0, 0, 9.95, 10])
    pause = Mock()
    monkeypatch.setattr(kafka, "monotonic", clock)
    monkeypatch.setattr(kafka, "sleep", pause)

    with pytest.raises(TimeoutError, match="events"):
        kafka.ready_topic_ids(admin, ["events"], 1)

    admin.describe_topics.assert_called_once()
    pause.assert_called_once_with(pytest.approx(0.05))
