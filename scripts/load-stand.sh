set -eu

profile=$1

if [ "$(uname -s)" != Linux ]; then
    echo "Run load tests on the dedicated Linux host." >&2
    exit 1
fi

if ! just --summary | tr ' ' '\n' | grep -Fxq -- "$profile"; then
    echo "Unknown load profile: $profile" >&2
    exit 1
fi

case "$profile" in
    load|load-*) ;;
    *) echo "Expected load or load-*." >&2; exit 1 ;;
esac

if [ -n "${TEST_COCKROACH_URL:-}" ] || [ -n "${DOCKER_HOST:-}" ] || [ "$(docker context show)" != default ]; then
    echo "Use the stand's local Docker daemon and temporary databases." >&2
    exit 1
fi

for tool in uv flock nohup git; do
    command -v "$tool" >/dev/null
done

docker info --format '{{.OSType}}' | grep -qx linux
docker compose version >&2
umask 077
mkdir -p .load-results
exec 9>.load-results/stand.lock
flock -n 9 || { echo "A load test is already running." >&2; exit 1; }

run=$(mktemp -d ".load-results/$(date -u +%Y%m%dT%H%M%SZ)-$profile-XXXXXX")
git rev-parse HEAD > "$run/revision"
git status --porcelain > "$run/changes"
nohup bash -es -- "$run" "$profile" > "$run/output.log" 2>&1 <<'RUN' &
run=$1
profile=$2
trap 'echo "$?" > "$run/exit-code"' EXIT

uv sync --locked --managed-python --python 3.15.1 < /dev/null
uv run --locked python -c "import sys; print(sys.version, sys.base_prefix)" < /dev/null
just "$profile" < /dev/null
RUN

echo "$!" > "$run/pid"
echo "$run"
