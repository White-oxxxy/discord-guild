from functools import cache
from pathlib import Path
from typing import Any

from google.protobuf import timestamp_pb2
from google.protobuf.descriptor_pb2 import FileDescriptorSet
from google.protobuf.descriptor_pool import DescriptorPool
from google.protobuf.json_format import MessageToDict, ParseDict
from google.protobuf.message import Message
from google.protobuf.message_factory import GetMessageClass

from src.infra.adapters.message_broker.integration_events.base import (
    BaseIntegrationEvent,
)
from src.infra.adapters.message_broker.integration_events.convertor import (
    IntegrationEventConvertor,
)


class ProtobufEventConvertor:
    @staticmethod
    @cache
    def _pool() -> DescriptorPool:
        pool = DescriptorPool()
        pool.AddSerializedFile(timestamp_pb2.DESCRIPTOR.serialized_pb)
        descriptors = FileDescriptorSet.FromString(
            Path(__file__).with_name("events.pb").read_bytes()
        )

        for descriptor in descriptors.file:
            pool.Add(descriptor)

        return pool

    @staticmethod
    def message_type(
        event_type: type[BaseIntegrationEvent], version: int
    ) -> type[Message]:
        name = f"discord.events.v{version}.{event_type.__name__}"
        descriptor = ProtobufEventConvertor._pool().FindMessageTypeByName(name)

        return GetMessageClass(descriptor)

    @staticmethod
    def to_message(event: BaseIntegrationEvent) -> Message:
        message_type = ProtobufEventConvertor.message_type(
            type(event), event.event_version
        )
        data = IntegrationEventConvertor.to_dict(event)
        return ParseDict(data, message_type())

    @staticmethod
    def to_dict(message: Message) -> dict[str, Any]:
        data = MessageToDict(
            message,
            preserving_proto_field_name=True,
            always_print_fields_with_no_presence=True,
        )

        for field in ("aggregate_version", "stream_position"):
            if field in data:
                data[field] = int(data[field])

        for name in ("discord_profile", "member_profile"):
            profile = data.get(name)
            if profile is None:
                continue

            for value in profile.values():
                if isinstance(value, dict):
                    value.setdefault("value", None)

        return data
