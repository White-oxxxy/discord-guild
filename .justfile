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

_stand-host:
    @test "{{os()}}" != macos || { echo 'Run load tests on the dedicated Linux host.' >&2; exit 1; }

stand $profile:
    @bash scripts/load-stand.sh "$profile"

load-taskiq: _stand-host
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL tests/integration/bootstrap/test_taskiq_load.py

load-worker-backlog: _stand-host
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL tests/integration/infra/adapters/test_worker_backlog_load.py

load-inbox-search: _stand-host
    GUILD_INBOX_SEARCH=1 GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short --show-capture=no -x tests/integration/infra/inbox_outbox/test_lease_load.py::test_mixed_lease_cost

load-lease-search: _stand-host
    GUILD_LEASE_SEARCH=1 just load-lease

load-lease-cluster: _stand-host
    GUILD_LEASE_CLUSTER=1 just load-lease

load-lease: _stand-host
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short --show-capture=no -x tests/integration/infra/inbox_outbox/test_lease_load.py

load-inbox-failures: _stand-host
    GUILD_COMPARE_DEFERRALS=failures just load-timeouts-cluster

load-fast-skips: _stand-host
    GUILD_COMPARE_DEFERRALS=fast just load-timeouts-cluster

load-repeated-skips: _stand-host
    GUILD_COMPARE_DEFERRALS=repeated just load-timeouts-cluster

load-reclaim-policy: _stand-host
    GUILD_COMPARE_RECLAIM=1 just load-reclaim

load-reclaim: _stand-host
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short -x tests/integration/infra/inbox_outbox/test_reclaim_load.py

load-skip-locked: _stand-host
    GUILD_COMPARE_DEFERRALS=skip just load-timeouts-cluster

load-deferrals: _stand-host
    GUILD_COMPARE_DEFERRALS=1 just load-timeouts-cluster

load-timeouts-cluster: _stand-host
    GUILD_TIMEOUT_CLUSTER=1 just load-timeouts

load-timeouts: _stand-host
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short -x tests/integration/infra/inbox_outbox/test_timeout_load.py

load-selector: _stand-host
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short --show-capture=no tests/integration/infra/inbox_outbox/test_selector_load.py

load-partitions: _stand-host
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short --show-capture=no tests/integration/infra/inbox_outbox/test_active_partitions_load.py

load-inbox-backlog: _stand-host
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL --tb=short tests/integration/infra/adapters/test_inbox_backlog_load.py

load-backlog: _stand-host
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL tests/integration/infra/adapters/test_backlog_load.py

load: _stand-host
    GUILD_LOAD_TESTS=1 uv run --locked pytest -q -s --log-level=CRITICAL tests/integration/infra/db/test_event_store_load.py tests/integration/infra/inbox_outbox/test_role_load.py tests/integration/infra/inbox_outbox/test_inbox_load.py tests/integration/infra/adapters/test_backlog_load.py tests/integration/infra/adapters/test_worker_backlog_load.py tests/integration/bootstrap/test_taskiq_load.py

load-uncoordinated: _stand-host
    GUILD_LOAD_TESTS=1 GUILD_LOAD_UNCOORDINATED=1 uv run --locked pytest -q -s --log-level=CRITICAL tests/integration/infra/db/test_event_store_load.py

load-sql-gateway: _stand-host
    GUILD_SQL_GATEWAY_TEST=1 uv run --locked pytest -q -s --tb=short tests/integration/infra/inbox_outbox/test_sql_gateway_load.py

load-reconnect: _stand-host
    GUILD_RECONNECT_TEST=1 uv run --locked pytest -q -s --tb=short tests/integration/infra/inbox_outbox/test_reconnect_load.py

load-mixed: _stand-host
    GUILD_LOAD_TESTS=1 GUILD_MIXED_LOAD=1 uv run --locked pytest -q -s --tb=short tests/integration/bootstrap/test_mixed_load.py

load-crdb-memory: _stand-host
    GUILD_MEMORY_PROFILE=1 just load-mixed

load-member-outbox: _stand-host
    just feature tests/integration/infra/inbox_outbox/test_member.py tests/integration/infra/inbox_outbox/test_member_recovery.py tests/integration/infra/inbox_outbox/test_member_revisions.py tests/integration/infra/inbox_outbox/test_evidence_subscription.py
    just load-commands-outbox

load-commands-outbox: _stand-host
    GUILD_COMPARE_OUTBOX=1 just load-commands-sql

load-directory-progress: _stand-host
    just feature tests/integration/infra/inbox_outbox/test_directory_positions.py tests/integration/infra/inbox_outbox/test_evidence_subscription.py tests/integration/infra/inbox_outbox/test_transaction_retry.py
    GUILD_COMPARE_PROGRESS=1 just load-handler-profile

load-handler-profile: _stand-host
    GUILD_HANDLER_PROFILE=1 GUILD_SQL_PHASES=1 GUILD_STORE_SQL=1 GUILD_COMPARE_SEARCH=1 just load-evidence-conflicts

load-search-latency: _stand-host
    GUILD_SEARCH_LATENCY=1 GUILD_COMPARE_SEARCH=1 just load-evidence-conflicts

load-search-transactions: _stand-host
    just feature tests/integration/infra/inbox_outbox/test_split_search.py tests/integration/infra/inbox_outbox/test_delivery_retry.py tests/integration/infra/inbox_outbox/test_transaction_retry.py tests/integration/infra/inbox_outbox/test_evidence_subscription.py
    GUILD_COMPARE_SEARCH=1 just load-evidence-conflicts

load-evidence-scaling: _stand-host
    GUILD_EVIDENCE_SCALING=1 just load-evidence-conflicts

load-evidence-conflicts: _stand-host
    GUILD_TRACE_CONFLICTS=1 GUILD_CONCURRENT_SAVE=1 just load-commands-rates

load-save-concurrent: _stand-host
    GUILD_CONCURRENT_SAVE=1 just load-commands-rates

load-profile-race: _stand-host
    just feature tests/integration/infra/inbox_outbox/test_member.py tests/integration/infra/inbox_outbox/test_transaction_retry.py

load-version-update: _stand-host
    just feature tests/integration/infra/db/test_event_store.py tests/integration/infra/inbox_outbox/test_member.py tests/integration/infra/inbox_outbox/test_transaction_retry.py
    GUILD_STORE_SQL=1 GUILD_VERSION_UPDATE=1 uv run --locked pytest -q -s --tb=short tests/integration/infra/db/test_version_update_load.py

load-save-batch: _stand-host
    just feature tests/integration/infra/inbox_outbox/test_member.py tests/integration/infra/inbox_outbox/test_member_recovery.py tests/integration/infra/inbox_outbox/test_member_revisions.py tests/integration/infra/inbox_outbox/test_transaction_retry.py tests/integration/infra/inbox_outbox/test_evidence_subscription.py
    GUILD_COMPARE_SAVE=1 just load-store-sql

load-open-stream: _stand-host
    just feature tests/integration/infra/db/test_event_store.py tests/integration/infra/inbox_outbox/test_member.py tests/integration/infra/inbox_outbox/test_role.py tests/integration/infra/inbox_outbox/test_coverage.py tests/integration/infra/inbox_outbox/test_transaction_retry.py
    GUILD_COMPARE_OPEN=1 just load-store-sql

load-store-sql: _stand-host
    GUILD_STORE_SQL=1 just load-commands-sql

load-commands-sql: _stand-host
    GUILD_SQL_PHASES=1 just load-commands-rates

load-commands-rates: _stand-host
    GUILD_RATES=1 just load-commands-paced

load-commands-paced: _stand-host
    GUILD_PACED=1 just load-commands-replicas

load-commands-replicas: _stand-host
    GUILD_COMMANDS_REPLICAS=1 uv run --locked pytest -q -s --tb=short tests/integration/infra/inbox_outbox/test_commands_replicas_load.py

load-commands-rounds: _stand-host
    GUILD_COMMANDS_ROUNDS=1 uv run --locked pytest -q -s --tb=short tests/integration/infra/inbox_outbox/test_commands_rounds_load.py

load-commands-idle: _stand-host
    GUILD_COMMANDS_IDLE=1 uv run --locked pytest -q -s --tb=short tests/integration/infra/inbox_outbox/test_commands_idle_load.py

load-commands-connection: _stand-host
    GUILD_COMMANDS_CONNECTION=1 uv run --locked pytest -q -s --tb=short tests/integration/infra/db/test_commands_connection.py tests/integration/infra/inbox_outbox/test_commands_connection_load.py tests/integration/infra/inbox_outbox/test_commands_parallel_load.py

load-crdb-healthcheck: _stand-host
    GUILD_CRDB_HEALTHCHECK=1 uv run --locked pytest -q -s --tb=short tests/integration/bootstrap/test_healthcheck_load.py

load-crdb-gc: _stand-host
    GUILD_GC_CONTROL=1 just load-mixed
