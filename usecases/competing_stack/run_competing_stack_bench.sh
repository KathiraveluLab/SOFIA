#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
PER_RUN="${1:-1000}"
K_RUNS="${2:-10}"
WORKERS="${3:-8}"
REDIS_HOST_PORT="${REDIS_HOST_PORT:-6379}"
CONSUL_HOST_PORT="${CONSUL_HOST_PORT:-8500}"
ENVOY_HOST_PORT="${ENVOY_HOST_PORT:-10000}"
ENVOY_ADMIN_PORT="${ENVOY_ADMIN_PORT:-9901}"

export REDIS_HOST_PORT CONSUL_HOST_PORT ENVOY_HOST_PORT ENVOY_ADMIN_PORT

cd "$SCRIPT_DIR"
cleanup() {
    docker compose down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "========================================================="
echo "  Starting Wired Competing Stack (Envoy+Consul+Redis)"
echo "  Ports: redis=${REDIS_HOST_PORT} consul=${CONSUL_HOST_PORT} envoy=${ENVOY_HOST_PORT}"
echo "========================================================="
docker compose up -d

echo "Waiting for Consul, Redis, and Envoy readiness..."
for _ in $(seq 1 30); do
    if curl -sf "http://127.0.0.1:${CONSUL_HOST_PORT}/v1/status/leader" >/dev/null \
       && curl -sf "http://127.0.0.1:${ENVOY_HOST_PORT}/health" >/dev/null; then
        break
    fi
    sleep 1
done

cd "$ROOT_DIR"
python3 "$SCRIPT_DIR/bench_competing_stack.py" \
    --per-run "$PER_RUN" \
    --runs "$K_RUNS" \
    --workers "$WORKERS" \
    --redis-port "$REDIS_HOST_PORT" \
    --consul-port "$CONSUL_HOST_PORT" \
    --envoy-port "$ENVOY_HOST_PORT" \
    --output "$ROOT_DIR/benchmarks/results/competing_stack_results.json"
