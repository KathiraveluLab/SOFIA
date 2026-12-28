#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
PER_RUN="${1:-1000}"
K_RUNS="${2:-10}"

cd "$SCRIPT_DIR"
cleanup() {
    docker compose down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "========================================================="
echo "  Starting Wired Competing Stack (Envoy+Consul+Redis)"
echo "========================================================="
docker compose up -d

echo "Waiting for Consul, Redis, and Envoy readiness..."
for _ in $(seq 1 30); do
    if curl -sf http://127.0.0.1:8500/v1/status/leader >/dev/null \
       && curl -sf http://127.0.0.1:10000/health >/dev/null; then
        break
    fi
    sleep 1
done

cd "$ROOT_DIR"
python3 "$SCRIPT_DIR/bench_competing_stack.py" \
    --per-run "$PER_RUN" \
    --runs "$K_RUNS" \
    --output "$ROOT_DIR/benchmarks/results/competing_stack_results.json"
