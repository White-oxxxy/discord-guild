infrastructure := env("DISCORD_INFRASTRUCTURE", "../discord-infrastructure")
local_env := if path_exists(".env") == "true" { " --env-file .env" } else { "" }
dev_env := if path_exists(".dev.env") == "true" { " --env-file .dev.env" } else { "" }
compose := "docker compose" + dev_env + local_env
services := compose + " -f docker_compose/compose.yaml"
cluster := compose + " -f docker_compose/cluster.yaml --profile cluster"

default:
    @just --list

cockroach:
    {{ services }} up -d --wait cockroach

cluster:
    {{ cluster }} up -d --wait --wait-timeout 120

cluster-down:
    {{ cluster }} down

cluster-sql:
    {{ cluster }} run --rm --no-deps --entrypoint cockroach init sql --insecure --host=haproxy:26257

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

metrics-exporter:
    uv run --locked python -m src.bootstrap.metrics_exporter

commands:
    uv run --locked python -m src.bootstrap.commands

scheduler:
    uv run --locked taskiq scheduler src.bootstrap.taskiq.scheduler:create_scheduler

worker:
    uv run --locked taskiq worker src.bootstrap.taskiq.worker:create_worker --receiver src.bootstrap.taskiq.receiver:ReviewReceiver --workers 1 --max-async-tasks 1 --max-prefetch 0

run-logs:
    bash -o pipefail -c 'CONFIG_PATH=config/config.toml uv run --locked python -m src.main | just --justfile "$1/.justfile" vector' _ "{{ infrastructure }}"

run-logs-docker:
    just --justfile "{{ infrastructure }}/.justfile" vector-up
    {{ compose }} -f docker_compose/app.yaml run --build --rm -T app

test-db-list:
    uv run --locked python -m tests.database

test-db-clean $database:
    uv run --locked python -m tests.database --clean "$database"

test:
    uv run --locked pytest --cov=src --ignore-glob='*_load.py'

[positional-arguments]
feature *targets:
    GUILD_LOAD_TESTS=0 uv run --locked pytest -q --ignore-glob='*_load.py' tests/unit "$@"

unit:
    uv run --locked pytest tests/unit

integration:
    uv run --locked pytest tests/integration --ignore-glob='*_load.py'

load-taskiq:
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL tests/integration/bootstrap/test_taskiq_load.py

load-worker-backlog:
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL tests/integration/infra/adapters/test_worker_backlog_load.py

load-inbox-search:
    GUILD_INBOX_SEARCH=1 GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short --show-capture=no -x tests/integration/infra/inbox_outbox/test_lease_load.py::test_mixed_lease_cost

load-lease-search:
    GUILD_LEASE_SEARCH=1 just load-lease

load-lease-cluster:
    GUILD_LEASE_CLUSTER=1 just load-lease

load-lease:
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short --show-capture=no -x tests/integration/infra/inbox_outbox/test_lease_load.py

load-selector:
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short --show-capture=no tests/integration/infra/inbox_outbox/test_selector_load.py

load-partitions:
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short --show-capture=no tests/integration/infra/inbox_outbox/test_active_partitions_load.py

load-backlog:
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL tests/integration/infra/adapters/test_backlog_load.py

load:
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL tests/integration/infra/db/test_event_store_load.py tests/integration/infra/inbox_outbox/test_role_load.py tests/integration/infra/inbox_outbox/test_inbox_load.py tests/integration/infra/adapters/test_backlog_load.py tests/integration/infra/adapters/test_worker_backlog_load.py tests/integration/bootstrap/test_taskiq_load.py

load-uncoordinated:
    GUILD_LOAD_TESTS=1 GUILD_LOAD_UNCOORDINATED=1 uv run --locked pytest -q -s --log-level=CRITICAL tests/integration/infra/db/test_event_store_load.py

load-sql-gateway:
    GUILD_SQL_GATEWAY_TEST=1 uv run --locked pytest -q -s --tb=short tests/integration/infra/inbox_outbox/test_sql_gateway_load.py

load-reconnect:
    GUILD_RECONNECT_TEST=1 uv run --locked pytest -q -s --tb=short tests/integration/infra/inbox_outbox/test_reconnect_load.py
