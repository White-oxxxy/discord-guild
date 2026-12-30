import json
from dataclasses import replace
from datetime import datetime
from uuid import UUID, uuid4

import pytest

from src.domain.event.coverage import GuildHistoryCoverageChangedDomainEvent
from src.domain.event.directory_sync import (
    GuildDirectorySyncCompletedDomainEvent,
    GuildDirectorySyncFailedDomainEvent,
    GuildDirectorySyncStartedDomainEvent,
)
from src.domain.event.history import HistoryDomainEvent
from src.domain.event.member import (
    GuildMemberJoinedDomainEvent,
    GuildMemberOpeningDomainEvent,
    GuildMemberProfileChangedDomainEvent,
    MemberFactTimeConfirmedDomainEvent,
    MemberFactTimeRevokedDomainEvent,
    MemberRoleAssignedDomainEvent,
    MemberRoleEndingTimeConfirmedDomainEvent,
    MemberRoleRetractedDomainEvent,
    MembershipCorrectedDomainEvent,
)
from src.domain.event.member_audit import GuildMemberAuditObservedDomainEvent
from src.domain.event.member_evidence import (
    MemberEvidenceInvalidatedDomainEvent,
    MemberJoinTimeObservedDomainEvent,
    MemberPresenceConfirmedDomainEvent,
)
from src.domain.event.member_reconciliation import (
    MemberReassessmentOpenedDomainEvent,
    MemberReassessmentTriggeredDomainEvent,
    MemberReconciliationAcceptedDomainEvent,
    MemberReconciliationEvidenceAddedDomainEvent,
    MemberReconciliationFinishedDomainEvent,
    MemberReconciliationOpenedDomainEvent,
    MemberReconciliationRejectedDomainEvent,
    MemberReconciliationUnchangedDomainEvent,
)
from src.domain.event.profile import DiscordProfileChangedDomainEvent
from src.domain.event.role import (
    GuildRoleChangedDomainEvent,
    GuildRoleDeletedDomainEvent,
)
from src.domain.event_store.exception import (
    CorruptedStreamException,
    EventNotRegisteredException,
)
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.coverage.base import HistoryGap
from src.domain.values.user import UserDiscordIdValue
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.db.convertors.contracts import HISTORY_EVENTS
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.exception import (
    DomainEventConversionException,
    ModelConversionException,
)
from src.infra.db.policies.stream import StreamKeyPolicy
from tests.factories.events import make_event


@pytest.mark.parametrize(
    "event_class",
    [
        MemberReconciliationAcceptedDomainEvent,
        MemberReconciliationRejectedDomainEvent,
        MemberReconciliationUnchangedDomainEvent,
    ],
)
def test_decision_member_version_compatibility(
    event_models: DomainEventModelMapper,
    event_class: type[MemberReconciliationFinishedDomainEvent],
) -> None:
    event = make_event(event_class)
    assert isinstance(event, MemberReconciliationFinishedDomainEvent)
    legacy = event_models.to_orm(event)

    assert "member_version" not in legacy.payload
    assert event_models.from_orm(legacy) == event

    current = replace(event, member_version=AggregateVersion(4))
    model = event_models.to_orm(current)

    assert model.payload["member_version"] == 4
    assert event_models.from_orm(model) == current


@pytest.mark.parametrize("version", [0, -1, True, 1.5, "2", {}])
def test_invalid_decision_member_version(
    event_models: DomainEventModelMapper,
    version: object,
) -> None:
    model = event_models.to_orm(make_event(MemberReconciliationAcceptedDomainEvent))
    model.payload["member_version"] = version

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


@pytest.mark.parametrize("event_class", HISTORY_EVENTS)
def test_domain_event_round_trip(
    event_models: DomainEventModelMapper,
    event_class: type[HistoryDomainEvent],
) -> None:
    event = make_event(event_class)
    event.aggregate_version = AggregateVersion(17)
    observation_id = uuid4()
    model = event_models.to_orm(event, observation_id=observation_id)

    assert model.observation_id == observation_id
    assert model.aggregate_version == 17
    assert model.schema_version == 1
    assert model.event_type == event.event_name
    assert not {
        "aggregate_id",
        "aggregate_version",
        "id",
        "created_at",
        "type",
        "version",
    }.intersection(model.payload)

    if isinstance(event, GuildMemberOpeningDomainEvent):
        assert "membership_id" not in model.payload

    model.payload = json.loads(json.dumps(model.payload))

    assert event_models.from_orm(model) == event


@pytest.mark.parametrize(
    ("event_type", "aggregate_type", "key"),
    [
        (DiscordProfileChangedDomainEvent, "DiscordProfile", '["22"]'),
        (GuildMemberJoinedDomainEvent, "GuildMember", '["11","22"]'),
        (MemberJoinTimeObservedDomainEvent, "MemberEvidence", '["11","22"]'),
        (MemberPresenceConfirmedDomainEvent, "MemberEvidence", '["11","22"]'),
        (MemberEvidenceInvalidatedDomainEvent, "MemberEvidence", '["11","22"]'),
        (GuildMemberAuditObservedDomainEvent, "GuildMemberAudit", '["11","55"]'),
        (GuildRoleChangedDomainEvent, "GuildRole", '["11","33"]'),
        (GuildRoleDeletedDomainEvent, "GuildRole", '["11","33"]'),
        (
            GuildHistoryCoverageChangedDomainEvent,
            "GuildHistoryCoverage",
            '["11","member_roles"]',
        ),
    ],
)
def test_stream_keys(
    event_type: type[HistoryDomainEvent],
    aggregate_type: str,
    key: str,
) -> None:
    event = make_event(event_type)
    convertor = AggregateStreamModelConvertor()
    stream = convertor.from_event(event)
    dto = convertor.from_orm(stream)

    assert stream.aggregate_type == aggregate_type
    assert stream.stream_key == key
    assert convertor.encode_key(StreamKeyPolicy.for_event(event)) == key
    assert dto.stream_key == tuple(json.loads(key))
    assert convertor.to_orm(dto).stream_key == key


@pytest.mark.parametrize(
    ("event_type", "key"),
    [
        (DiscordProfileChangedDomainEvent, '[null,"22"]'),
        (DiscordProfileChangedDomainEvent, '["11","22"]'),
        (GuildMemberAuditObservedDomainEvent, '["55"]'),
        (GuildRoleChangedDomainEvent, '["33"]'),
        (GuildMemberJoinedDomainEvent, '["22"]'),
        (GuildMemberJoinedDomainEvent, '["11",22]'),
        (GuildMemberJoinedDomainEvent, '["11"," "]'),
        (GuildHistoryCoverageChangedDomainEvent, "invalid"),
    ],
)
def test_invalid_stream_key(
    event_type: type[HistoryDomainEvent],
    key: str,
) -> None:
    stream = AggregateStreamModelConvertor.from_event(make_event(event_type))
    stream.stream_key = key

    with pytest.raises(ModelConversionException):
        AggregateStreamModelConvertor.from_orm(stream)


def test_partial_profiles(event_models: DomainEventModelMapper) -> None:
    profile = event_models.to_orm(make_event(DiscordProfileChangedDomainEvent))
    member = event_models.to_orm(make_event(GuildMemberProfileChangedDomainEvent))

    assert profile.payload["profile"] == {"global_name": None, "is_bot": False}
    assert member.payload["profile"] == {"nickname": None, "banner_hash": "banner"}


def test_invalid_event_metadata(event_models: DomainEventModelMapper) -> None:
    event = make_event(GuildMemberJoinedDomainEvent)
    model = event_models.to_orm(event)
    model.schema_version = 2

    with pytest.raises(EventNotRegisteredException):
        event_models.from_orm(model)

    assert isinstance(event, GuildMemberJoinedDomainEvent)
    event.membership_id = uuid4()

    with pytest.raises(DomainEventConversionException):
        event_models.to_orm(event)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("aggregate_version", 42),
        pytest.param("membership_id", str(uuid4()), id="mismatched-membership-id"),
        ("unknown", "unexpected"),
        ("observation", {}),
        ("occurred_at", "2026-01-01T10:00:00"),
    ],
)
def test_invalid_payload(
    event_models: DomainEventModelMapper,
    field: str,
    value: object,
) -> None:
    model = event_models.to_orm(make_event(GuildMemberJoinedDomainEvent))
    model.payload[field] = value

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("membership_id", str(UUID(int=0))),
        ("fact_id", str(UUID(int=0))),
        ("revision", 1),
        ("occurred_at", "2026-01-01T10:00:00+03:00"),
    ],
)
def test_invalid_confirmation_payload(
    event_models: DomainEventModelMapper,
    field: str,
    value: object,
) -> None:
    model = event_models.to_orm(make_event(MemberFactTimeConfirmedDomainEvent))
    model.payload[field] = value

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


@pytest.mark.parametrize("role_id", ["-1", "0", str(2**64), 33])
def test_invalid_stored_role(
    event_models: DomainEventModelMapper, role_id: object
) -> None:
    model = event_models.to_orm(make_event(MemberRoleAssignedDomainEvent))
    model.payload["role_id"] = role_id

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


def test_invalid_stored_metadata(event_models: DomainEventModelMapper) -> None:
    model = event_models.to_orm(make_event(GuildMemberJoinedDomainEvent))
    model.created_at = datetime(2026, 12, 18)

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)

    model = event_models.to_orm(make_event(DiscordProfileChangedDomainEvent))
    model.event_id = UUID(int=0)

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


def test_coverage_legacy_checkpoint_and_corrupt_intervals(
    event_models: DomainEventModelMapper,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    gap: HistoryGap,
) -> None:
    event = replace(coverage_event, gap=gap)
    model = event_models.to_orm(event)
    model.payload["checkpoint"].pop("collector_version", None)

    assert event_models.from_orm(model) == event

    interval = model.payload["gap"]["remaining"][0]
    interval["end_at"] = interval["start_at"]

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("collector_version", 0),
        ("collector_version", True),
        ("stream_position", -1),
        ("checked_through_at", "2026-01-01T10:00:00"),
    ],
)
def test_invalid_stored_checkpoint(
    event_models: DomainEventModelMapper,
    coverage_event: GuildHistoryCoverageChangedDomainEvent,
    field: str,
    value: object,
) -> None:
    model = event_models.to_orm(coverage_event)
    model.payload["checkpoint"][field] = value

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


def test_role_payload_distinguishes_unknown_fields_from_zero(
    event_models: DomainEventModelMapper,
) -> None:
    event = make_event(GuildRoleChangedDomainEvent)
    assert isinstance(event, GuildRoleChangedDomainEvent)

    model = event_models.to_orm(event)

    assert model.payload["details"] == {"name": "Mods", "position": 0}
    assert model.payload["observation"]["key"] == {"guild_id": "11", "role_id": "33"}

    event.details = replace(event.details, color=0, permissions=0)
    model = event_models.to_orm(event)

    assert model.payload["details"]["color"] == 0
    assert model.payload["details"]["permissions"] == 0
    assert event_models.from_orm(model) == event


@pytest.mark.parametrize(
    ("section", "field", "value"),
    [
        ("details", "name", " "),
        ("details", "position", -1),
        ("details", "color", 0x1000000),
        ("details", "permissions", False),
        ("details", "unknown", "unexpected"),
        ("observation", "key", {"guild_id": "11", "role_id": "0"}),
        ("observation", "key", {"guild_id": 11, "role_id": "33"}),
        ("observation", "stream_position", 0),
        ("observation", "occurred_at", "2026-12-03T00:00:00+00:00"),
        ("observation", "observed_at", "2026-12-01T00:00:00"),
    ],
)
def test_invalid_role_payload(
    event_models: DomainEventModelMapper,
    section: str,
    field: str,
    value: object,
) -> None:
    model = event_models.to_orm(make_event(GuildRoleChangedDomainEvent))
    model.payload[section][field] = value

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


def test_role_deletion_rejects_state(event_models: DomainEventModelMapper) -> None:
    model = event_models.to_orm(make_event(GuildRoleDeletedDomainEvent))

    assert "details" not in model.payload
    model.payload["details"] = {"name": "Mods", "position": 0}

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


@pytest.mark.parametrize(
    ("section", "field", "value"),
    [
        ("observation", "source", "gateway"),
        ("entry", "audit_entry_id", "0"),
        ("entry", "audit_created_at", "2027-01-01T00:00:00+00:00"),
        ("entry", "removed_role_ids", ["33"]),
        ("entry", "action", "kick"),
    ],
)
def test_invalid_stored_member_audit(
    event_models: DomainEventModelMapper, section: str, field: str, value: object
) -> None:
    event = make_event(GuildMemberAuditObservedDomainEvent)
    model = event_models.to_orm(event)
    model.payload[section][field] = value

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


@pytest.mark.parametrize(
    ("event_type", "field", "value"),
    [
        (GuildDirectorySyncCompletedDomainEvent, "item_count", -1),
        (GuildDirectorySyncCompletedDomainEvent, "item_count", 2**32),
        (GuildDirectorySyncFailedDomainEvent, "failure_code", "not a code"),
    ],
)
def test_invalid_stored_sync_result(
    event_models: DomainEventModelMapper,
    event_type: type[HistoryDomainEvent],
    field: str,
    value: object,
) -> None:
    model = event_models.to_orm(make_event(event_type))
    model.payload[field] = value

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


def test_directory_sync_key_and_invalid_stored_position(
    event_models: DomainEventModelMapper,
) -> None:
    event = make_event(GuildDirectorySyncStartedDomainEvent)
    assert isinstance(event, GuildDirectorySyncStartedDomainEvent)
    stream = AggregateStreamModelConvertor.from_event(event)

    assert stream.aggregate_type == "GuildDirectorySync"
    assert json.loads(stream.stream_key) == ["11", str(event.observation.sync_id)]

    model = event_models.to_orm(event)
    model.payload["observation"]["stream_position"] = 2**64

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


@pytest.mark.parametrize(
    ("event_type", "field", "value"),
    [
        (MembershipCorrectedDomainEvent, "revision", 2**32),
        (MembershipCorrectedDomainEvent, "occurred_at", None),
        (MembershipCorrectedDomainEvent, "occurred_at", "2026-01-01T10:00:00+03:00"),
        (MemberRoleRetractedDomainEvent, "fact_id", str(UUID(int=0))),
        (
            MemberRoleEndingTimeConfirmedDomainEvent,
            "departure_fact_id",
            str(UUID(int=0)),
        ),
        (MemberRoleEndingTimeConfirmedDomainEvent, "departure_fact_id", None),
        (MemberRoleEndingTimeConfirmedDomainEvent, "departure_fact_id", "invalid"),
        (MemberRoleEndingTimeConfirmedDomainEvent, "occurred_at", None),
        (MemberRoleRetractedDomainEvent, "revision", 1),
        (MemberRoleRetractedDomainEvent, "occurred_at", "2026-01-01T10:00:00Z"),
    ],
)
def test_invalid_revision_payload(
    event_models: DomainEventModelMapper,
    event_type: type[HistoryDomainEvent],
    field: str,
    value: object,
) -> None:
    model = event_models.to_orm(make_event(event_type))
    model.payload[field] = value

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


def test_reject_mismatched_evidence_key(event_models: DomainEventModelMapper) -> None:
    event = make_event(MemberJoinTimeObservedDomainEvent)
    model = event_models.to_orm(event)
    model.payload["key"]["user_id"] = "33"

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("observation_id", str(UUID(int=0))),
        ("reason", " "),
    ],
)
def test_reject_invalid_evidence_invalidation(
    event_models: DomainEventModelMapper, field: str, value: str
) -> None:
    model = event_models.to_orm(make_event(MemberEvidenceInvalidatedDomainEvent))
    model.payload[field] = value

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


@pytest.mark.parametrize("field", ["original_observation_id", "membership_id"])
def test_presence_requires_valid_identifiers(
    event_models: DomainEventModelMapper, field: str
) -> None:
    model = event_models.to_orm(make_event(MemberPresenceConfirmedDomainEvent))
    model.payload[field] = str(UUID(int=0))

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


def test_presence_cannot_reference_itself(event_models: DomainEventModelMapper) -> None:
    model = event_models.to_orm(make_event(MemberPresenceConfirmedDomainEvent))
    model.payload["original_observation_id"] = model.payload["evidence"]["observation"][
        "observation_id"
    ]

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


@pytest.mark.parametrize(
    ("event_type", "field", "invalid"),
    [
        (MemberFactTimeRevokedDomainEvent, "time_event_id", str(UUID(int=0))),
        pytest.param(
            MemberReconciliationOpenedDomainEvent,
            "decision_id",
            str(uuid4()),
            id="mismatched-decision-id",
        ),
        (MemberReconciliationEvidenceAddedDomainEvent, "evidence_id", str(UUID(int=0))),
        (MemberReconciliationRejectedDomainEvent, "reason", " "),
        (MemberReconciliationRejectedDomainEvent, "review_version", 0),
        (MemberReconciliationRejectedDomainEvent, "evidence_version", -1),
        (MemberReconciliationRejectedDomainEvent, "decided_at", "2026-01-01T00:00:00"),
    ],
)
def test_invalid_stored_review_fields(
    event_models: DomainEventModelMapper,
    event_type: type[HistoryDomainEvent],
    field: str,
    invalid: object,
) -> None:
    model = event_models.to_orm(make_event(event_type))
    model.payload[field] = invalid

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)


def test_stored_review_rejects_changed_member(
    event_models: DomainEventModelMapper,
) -> None:
    opening = make_event(MemberReconciliationOpenedDomainEvent)
    assert isinstance(opening, MemberReconciliationOpenedDomainEvent)
    opening.aggregate_version = AggregateVersion(1)
    added = MemberReconciliationEvidenceAddedDomainEvent(
        aggregate_id=opening.aggregate_id,
        aggregate_version=AggregateVersion(2),
        key=replace(opening.key, user_id=UserDiscordIdValue("33")),
        decision_id=opening.decision_id,
        evidence_id=uuid4(),
    )

    with pytest.raises(CorruptedStreamException):
        event_models.from_stream(
            [event_models.to_orm(opening), event_models.to_orm(added)],
            version=2,
            aggregate_type="MemberReconciliation",
            stream_key=json.dumps(
                ["11", str(opening.decision_id)], separators=(",", ":")
            ),
        )


@pytest.mark.parametrize(
    "event_type",
    [MemberReassessmentOpenedDomainEvent, MemberReassessmentTriggeredDomainEvent],
)
@pytest.mark.parametrize(
    "field", ["decision_id", "result_event_id", "trigger_event_id"]
)
def test_invalid_reassessment_reference(
    event_models: DomainEventModelMapper,
    event_type: type[HistoryDomainEvent],
    field: str,
) -> None:
    model = event_models.to_orm(make_event(event_type))
    model.payload["reference"][field] = str(uuid4())

    with pytest.raises(DomainEventConversionException):
        event_models.from_orm(model)
