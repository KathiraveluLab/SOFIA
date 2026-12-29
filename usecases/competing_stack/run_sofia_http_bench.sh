#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
PER_RUN="${1:-1000}"
K_RUNS="${2:-10}"
WORKERS="${3:-8}"
HOST_PORT="${SOFIA_HTTP_PORT:-18080}"
CONTAINER_NAME="sofia-http-bench"

cleanup() {
    docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cleanup

echo "========================================================="
echo "  Starting SOFIA HTTP-Ingress Benchmark Server (OTP 27)"
echo "  Port: ${HOST_PORT} -> 8080 (uncapped CPUs)"
echo "========================================================="
docker run -d --name "$CONTAINER_NAME" \
    -p "${HOST_PORT}:8080" \
    -v "${ROOT_DIR}:/workspace" \
    -w /workspace \
    erlang:27 \
    bash -lc "rm -rf /tmp/sofia_http_run && mkdir -p /tmp/sofia_http_run && cp -a /workspace/src /workspace/rebar.config /workspace/rebar.lock /workspace/usecases /tmp/sofia_http_run/ && cd /tmp/sofia_http_run && rebar3 compile && erlc -o /tmp/sofia_http_run/_build/default/lib/sofia/ebin usecases/competing_stack/sofia_http_bench_server.erl && erl -noshell -pa _build/default/lib/*/ebin -eval 'sofia_http_bench_server:start(8080).'"

echo "Waiting for SOFIA HTTP gateway readiness..."
for _ in $(seq 1 90); do
    if curl -sf "http://127.0.0.1:${HOST_PORT}/health" >/dev/null 2>&1; then
        echo "SOFIA HTTP gateway ready!"
        break
    fi
    sleep 1
done

if ! curl -sf "http://127.0.0.1:${HOST_PORT}/health" >/dev/null 2>&1; then
    echo "ERROR: SOFIA HTTP gateway failed to start. Container logs:" >&2
    docker logs "$CONTAINER_NAME" >&2 || true
    exit 1
fi

python3 "$SCRIPT_DIR/bench_sofia_http.py" \
    --host 127.0.0.1 \
    --port "$HOST_PORT" \
    --per-run "$PER_RUN" \
    --runs "$K_RUNS" \
    --workers "$WORKERS" \
    --container "$CONTAINER_NAME" \
    --output "$ROOT_DIR/benchmarks/results/sofia_http_results.json"
