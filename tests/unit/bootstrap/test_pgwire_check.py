from pathlib import Path
from struct import pack


def test_pgwire_readiness_sequence() -> None:
    config = Path("docker_compose/haproxy/haproxy.cfg").read_text()
    rules = [line.strip() for line in config.splitlines() if "tcp-check " in line]
    startup = (
        pack("!I", 3 << 16) + b"user\x00guild_probe\x00database\x00defaultdb\x00\x00"
    )
    message = pack("!I", len(startup) + 4) + startup
    ready = b"Z" + pack("!I", 5) + b"I"

    assert rules[0] == "tcp-check connect port 8080"
    assert "/health?ready=1" in rules[1]
    assert "200" in rules[2]
    assert rules[3:] == [
        "tcp-check connect",
        f"tcp-check send-binary {message.hex()}",
        f"tcp-check expect binary {ready.hex()}",
    ]
