set -euo pipefail

if [[ "${GITHUB_ACTIONS:-}" != true || "${RUNNER_OS:-}" != Linux ]]; then
    echo "Use a GitHub Actions Linux runner." >&2
    exit 1
fi

if [[ -n "${TEST_COCKROACH_URL:-}" || -n "${DOCKER_HOST:-}" || -n "${DOCKER_CONTEXT:-}" ]]; then
    echo "Use only the runner's local Docker and temporary databases." >&2
    exit 1
fi

revision=$(git rev-parse HEAD)

if [[ "$revision" != "$GITHUB_SHA" ]]; then
    echo "The checkout does not match the requested revision." >&2
    exit 1
fi

raw_targets=${TARGETS:-}
read -r -a targets <<< "${raw_targets//$'\n'/ }"
needs_docker=false

case "$PROFILE" in
    feature)
        test_command=(just feature)
        ;;
    selected)
        if (( ${#targets[@]} == 0 )); then
            echo "Provide at least one test path or pytest node ID." >&2
            exit 1
        fi

        test_command=(uv run --locked pytest)

        if [[ "${SELECTED_COVERAGE:-false}" == true ]]; then
            test_command+=(--cov=src)
        fi
        ;;
    unit|contract)
        test_command=(just "$PROFILE")
        ;;
    migrations)
        needs_docker=true
        test_command=(uv run --locked pytest tests/integration/infra/db
            -k 'test_alembic or migration or upgrade or downgrade')
        ;;
    integration|test)
        needs_docker=true
        test_command=(just "$PROFILE")
        ;;
    *)
        echo "Unknown test profile." >&2
        exit 1
        ;;
esac

if [[ "$PROFILE" != feature && "$PROFILE" != selected && ${#targets[@]} != 0 ]]; then
    echo "Only feature and selected accept test targets." >&2
    exit 1
fi

for target in "${targets[@]}"; do
    path=${target%%::*}
    path=${path%/}

    if [[ ! "$path" =~ ^tests/(unit|contract|integration)(/|$) ||
          "$path" == *_load.py || "$(realpath -e -- "$path")" != "$PWD/$path" ]]; then
        echo "Expected an existing, non-load test path within the selected checkout." >&2
        exit 1
    fi

    if [[ "$path" == tests/integration || "$path" == tests/integration/* ]]; then
        needs_docker=true
    elif [[ "$PROFILE" == feature ]]; then
        echo "Feature runs the entire unit suite. Add integration targets only." >&2
        exit 1
    fi
done

mkdir -p "$REPORT"
{
    echo "revision=$revision"
    echo "profile=$PROFILE"
    printf 'command='
    printf '%q ' "${test_command[@]}" "${targets[@]}"
    printf '\n'
    uv --version
    just --version
    uv run --locked python -c "import sys; print(sys.version, sys.base_prefix)"

    if [[ "$needs_docker" == true ]]; then
        [[ "$(docker context show)" == default ]]
        docker version
        docker compose version
    fi
} > "$REPORT/runner.txt"

export GUILD_LOAD_TESTS=0
export PYTHONUNBUFFERED=1
export PYTEST_ADDOPTS="--junitxml=$REPORT/junit.xml --tb=short --durations=10 --ignore-glob=*_load.py"

if [[ "$PROFILE" == test || ( "$PROFILE" == selected && "${SELECTED_COVERAGE:-false}" == true ) ]]; then
    PYTEST_ADDOPTS+=" --cov-report=term --cov-report=xml:$REPORT/coverage.xml"
fi

"${test_command[@]}" "${targets[@]}" 2>&1 | tee "$REPORT/pytest.log"
