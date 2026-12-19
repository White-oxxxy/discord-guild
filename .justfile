infrastructure := env("DISCORD_INFRASTRUCTURE", "../discord-infrastructure")
local_env := if path_exists(".env") == "true" { " --env-file .env" } else { "" }
dev_env := if path_exists(".dev.env") == "true" { " --env-file .dev.env" } else { "" }
compose := "docker compose" + dev_env + local_env
services := compose + " -f docker_compose/compose.yaml"

default:
    @just --list

cockroach:
    {{ services }} up -d --wait cockroach

cockroach-down:
    {{ services }} stop cockroach

sql:
    {{ services }} exec cockroach cockroach sql --insecure

revision $message:
    uv run --locked alembic revision --autogenerate -m "$message"

migrate:
    uv run --locked alembic upgrade head

downgrade:
    uv run --locked alembic downgrade -1

history:
    uv run --locked alembic history

current:
    uv run --locked alembic current

run-logs:
    bash -o pipefail -c 'CONFIG_PATH=config/config.toml uv run --locked python -m src.main | just --justfile "$1/.justfile" vector' _ "{{ infrastructure }}"

run-logs-docker:
    just --justfile "{{ infrastructure }}/.justfile" vector-up
    {{ compose }} -f docker_compose/app.yaml run --build --rm -T app

test:
    uv run --locked pytest --cov=src

unit:
    uv run --locked pytest tests/unit

integration:
    uv run --locked pytest tests/integration
