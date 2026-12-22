set -euo pipefail

if [[ ! "$PROFILE" =~ ^load(-[a-z]+)*$ ]] || ! just --summary | tr ' ' '\n' | grep -Fx -- "$PROFILE" >/dev/null; then
    echo "Unknown load profile" >&2
    exit 1
fi

if [[ -n "${TEST_COCKROACH_URL:-}" || -n "${DOCKER_HOST:-}" ]]; then
    echo "Use only the runner's local Docker and temporary databases." >&2
    exit 1
fi

sample_host() {
    echo 'timestamp_utc,available_kib,swap_free_kib,disk_free_kib'
    while true; do
        awk -v now="$(date -u +%FT%TZ)" -v disk="$(df -Pk . | awk 'END {print $4}')" '
            /^MemAvailable:/ {available=$2}
            /^SwapFree:/ {swap=$2}
            END {print now "," available "," swap "," disk}
        ' /proc/meminfo
        sleep 15
    done
}

sample_host > "$REPORT/host.csv" &
sampler=$!
trap 'kill "$sampler" 2>/dev/null || true' EXIT

export PYTEST_ADDOPTS="--junitxml=$REPORT/junit.xml"
export PYTHONUNBUFFERED=1
just "$PROFILE" > "$REPORT/pytest.log" 2>&1
