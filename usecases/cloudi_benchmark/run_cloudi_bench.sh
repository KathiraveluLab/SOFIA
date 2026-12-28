#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
PER_RUN="${1:-5000}"
K_RUNS="${2:-10}"
IMAGE_TAG="sofia-cloudi-bench:2.0.7"

echo "========================================================="
echo "  Building CloudI Same-BEAM Benchmark Image"
echo "========================================================="
docker build -t "$IMAGE_TAG" "$SCRIPT_DIR"

echo "Running CloudI vs. SOFIA same-BEAM comparison..."
mkdir -p "$ROOT_DIR/benchmarks/results"
docker run --rm \
    -v "$ROOT_DIR:/workspace" \
    -w /workspace \
    "$IMAGE_TAG" \
    bash -lc "
        CLOUDI_PA=\$(ls -d /opt/cloudi/lib/cloudi_core-*/ebin /opt/cloudi/lib/cloudi_service_api-*/ebin /opt/cloudi/lib/*/ebin 2>/dev/null | tr '\n' ' ')
        erlc -pa \$CLOUDI_PA -o /tmp usecases/cloudi_benchmark/cloudi_bench_service.erl
        erl -noshell -pa /tmp \$CLOUDI_PA -eval \"cloudi_bench_service:run_bench(${PER_RUN}, ${K_RUNS}), init:stop().\"
    "
