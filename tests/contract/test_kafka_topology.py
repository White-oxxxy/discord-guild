from pathlib import Path

from discord_python_common.kafka import KafkaTopology, KafkaTopologyConfig

from src.infra.adapters.inbox_outbox.convertors.contracts import (
    create_integration_event_type_map,
)
from src.infra.adapters.message_broker.routing import KafkaEventRouter
from src.infra.config_loader import load_config


def test_common_resolves_pinned_guild_subscriptions(tmp_path: Path) -> None:
    path = tmp_path / "topology.toml"
    path.write_text("""
cluster_id = "MkU3OEVBNTcwNTJENDM2Qk"

[[bindings]]
logical_name = "discord.collector.directory.v1"
physical_name = "discord.collector.directory.v1"
topic_id = "fYFXjbGmT32TyW2oM-SmNw"

[[bindings]]
logical_name = "discord.collector.coverage.v1"
physical_name = "discord.collector.coverage.v1.g2"
topic_id = "9cJdhEzRRmSQnnW14zew1Q"
""")
    config = load_config(KafkaTopologyConfig, path=path)
    contracts = create_integration_event_type_map()
    incoming = {
        event.__name__
        for event in contracts.values()
        if not contracts.can_publish(event)
    }
    topology = KafkaTopology(config, required=set(KafkaEventRouter().topics(incoming)))

    assert topology.cluster_id == "MkU3OEVBNTcwNTJENDM2Qk"
    assert topology.by_logical("discord.collector.directory.v1").physical_name == (
        "discord.collector.directory.v1"
    )
    assert topology.by_physical("discord.collector.coverage.v1.g2").logical_name == (
        "discord.collector.coverage.v1"
    )
