#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
PER_RUN="${1:-5000}"
K_RUNS="${2:-10}"
IMAGE_TAG="sofia-cloudi-bench:2.0.7"

if ! docker image inspect "$IMAGE_TAG" >/dev/null 2>&1; then
    echo "========================================================="
    echo "  Building CloudI + SOFIA Same-BEAM Benchmark Image"
    echo "========================================================="
    docker build -t "$IMAGE_TAG" "$SCRIPT_DIR"
fi

echo "Running CloudI and SOFIA on the exact same container/BEAM runtime..."
mkdir -p "$ROOT_DIR/benchmarks/results"
docker run --rm \
    -v "$ROOT_DIR:/workspace" \
    -w /workspace \
    "$IMAGE_TAG" \
    bash /workspace/usecases/cloudi_benchmark/run_inside.sh "$PER_RUN" "$K_RUNS"
