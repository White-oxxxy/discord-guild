from pathlib import Path
from traceback import format_exception

import pytest

from src.bootstrap.config import Config
from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.exception import LoggingConfigurationException
from src.infra.config_loader import load_config
from src.infra.db.settings import CockroachSettings
from src.infra.exception import ConfigError


def test_default_config_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("CONFIG_PATH", raising=False)

    path = tmp_path / "config" / "config.toml"
    path.parent.mkdir()
    path.write_text('[logging]\nformat = "console"\n')

    assert load_config(Config).logging.format == "console"


def test_explicit_path_and_scope(
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    config_path.write_text('[logging]\nlevel = "ERROR"\n')

    path = config_path.with_name("custom.toml")
    path.write_text('[logging]\nlevel = "DEBUG"\n[other]\n')

    assert load_config(Config).logging.level == "ERROR"
    assert load_config(LoggingConfig, "logging", path) == LoggingConfig(level="DEBUG")
    assert load_config(Config, ("logging",), path).logging.level == "DEBUG"

    with pytest.raises(ConfigError, match="other"):
        load_config(Config, path=path)


@pytest.mark.parametrize(
    ("text", "field"),
    [
        ('[logging]\nunknown = "sensitive-value"', "logging.unknown"),
        ('[logging]\nlevel = ["sensitive-value"]', "logging.level"),
        ('[logging]\nlevel = "sensitive-value', "TOML"),
        (
            '[cockroach]\nhost="db"\nuser="app"\ndatabase="guild"\n'
            'password="sensitive-value"',
            "cockroach.password",
        ),
    ],
)
def test_invalid_config(
    config_path: Path,
    text: str,
    field: str,
) -> None:
    config_path.write_text(text)

    with pytest.raises(ConfigError) as error:
        load_config(Config, path=config_path)

    assert field in str(error.value)
    assert "sensitive-value" not in "".join(format_exception(error.value))


@pytest.mark.parametrize("field", ["level", "format"])
def test_logging_validator_runs_on_load(
    config_path: Path,
    field: str,
) -> None:
    config_path.write_text(f'[logging]\n{field} = "sensitive-value"')

    with pytest.raises(LoggingConfigurationException) as error:
        load_config(Config, path=config_path)

    assert "sensitive-value" not in "".join(format_exception(error.value))

    with pytest.raises(LoggingConfigurationException):
        load_config(LoggingConfig, "logging", config_path)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("host", '" "'),
        ("host", '"sensitive-value@db"'),
        ("port", "0"),
        ("port", "65536"),
        ("pool_size", "0"),
        ("max_overflow", "-1"),
        ("pool_timeout_seconds", "0"),
        ("connect_timeout_seconds", "-1"),
        ("command_timeout_seconds", "0"),
        ("read_isolation_level", '"READ UNCOMMITTED"'),
        ("inbox_page_isolation_level", '"READ UNCOMMITTED"'),
        ("retry.max_attempts", "0"),
        ("retry.initial_delay_ms", "0"),
        ("retry.max_delay_ms", "24"),
        ("database", '" "'),
        ("user", '" "'),
    ],
)
def test_cockroach_validator_runs_on_load(
    config_path: Path,
    field: str,
    value: str,
) -> None:
    settings = {"host": '"db"', "user": '"app"', "database": '"guild"'}
    settings[field] = value
    section = "\n".join(f"{key} = {item}" for key, item in settings.items())
    config_path.write_text(f"[cockroach]\n{section}")

    with pytest.raises(ConfigError) as error:
        load_config(Config, path=config_path)

    assert str(error.value) == f"Invalid cockroach.{field}"
    assert "sensitive-value" not in "".join(format_exception(error.value))

    with pytest.raises(ConfigError, match=field):
        load_config(CockroachSettings, "cockroach", config_path)


def test_missing_section(config_path: Path) -> None:
    with pytest.raises(ConfigError, match="logging"):
        load_config(LoggingConfig, "logging", config_path)

    with pytest.raises(ConfigError, match="logging"):
        load_config(Config, ("logging",), config_path)


def test_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="Cannot read TOML"):
        load_config(Config, path=tmp_path / "missing.toml")


@pytest.mark.parametrize(
    ("option", "expected"),
    [
        ("", "SERIALIZABLE"),
        ('read_isolation_level = "READ COMMITTED"', "READ COMMITTED"),
    ],
)
def test_read_isolation_level(config_path: Path, option: str, expected: str) -> None:
    config_path.write_text(
        f'[cockroach]\nhost = "db"\nuser = "app"\ndatabase = "guild"\n{option}\n'
    )

    settings = load_config(CockroachSettings, "cockroach", config_path)

    assert settings.read_isolation_level == expected
    assert settings.inbox_page_isolation_level == "READ COMMITTED"
