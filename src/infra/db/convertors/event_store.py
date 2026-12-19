import json
from operator import attrgetter

from adaptix import P, Retort, validator
from adaptix.conversion import from_param, impl_converter, link, link_function
from adaptix.load_error import LoadError

from src.domain.event.history import HistoryDomainEvent
from src.domain.event_store.base import AggregateType, StreamKey
from src.domain.validators.values import non_blank
from src.infra.db.convertors.base import model_converter
from src.infra.db.dto.event_store import AggregateStreamDTO, StreamKeyParts
from src.infra.db.exception import ModelConversionException
from src.infra.db.models.event_store import AggregateStreamModel
from src.infra.db.policies.stream import StreamKeyPolicy


def _encode_key(key: StreamKeyParts) -> str:
    return json.dumps(key, separators=(",", ":"), ensure_ascii=False)


_retort = Retort(recipe=[validator(str, non_blank)])
_profile_key = _retort.get_loader(tuple[str])
_guild_key = _retort.get_loader(tuple[str, str])


def _decode_key(model: AggregateStreamModel) -> StreamKeyParts:
    try:
        aggregate_type = AggregateType(model.aggregate_type)
        parts = json.loads(model.stream_key)

        if aggregate_type is AggregateType.DISCORD_PROFILE:
            return _profile_key(parts)

        return _guild_key(parts)
    except (ValueError, LoadError, TypeError) as err:
        raise ModelConversionException() from err


class AggregateStreamModelConvertor:
    to_orm = model_converter(
        AggregateStreamDTO,
        AggregateStreamModel,
        recipe=[link(P.stream_key, P.stream_key, coercer=_encode_key)],
    )
    from_orm = model_converter(
        AggregateStreamModel,
        AggregateStreamDTO,
        recipe=[link_function(_decode_key, P.stream_key)],
    )

    @staticmethod
    def encode_key(key: StreamKey) -> str:
        return _encode_key(StreamKeyPolicy.parts(key))

    @staticmethod
    @impl_converter(
        recipe=[
            link(P.aggregate_id, P.aggregate_id, coercer=attrgetter("value")),
            link(P.aggregate_version, P.current_version, coercer=attrgetter("value")),
            link(P.created_at, P.updated_at),
            link(
                from_param("key"),
                P.aggregate_type,
                coercer=attrgetter("aggregate_type.value"),
            ),
            link(
                from_param("key"),
                P.stream_key,
                coercer=StreamKeyPolicy.parts,
            ),
        ]
    )
    def _to_dto(
        event: HistoryDomainEvent,
        key: StreamKey,
    ) -> AggregateStreamDTO: ...

    @classmethod
    def from_event(cls, event: HistoryDomainEvent) -> AggregateStreamModel:
        return cls.to_orm(cls._to_dto(event, StreamKeyPolicy.for_event(event)))
