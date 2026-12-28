#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
PER_RUN="${1:-5000}"
K_RUNS="${2:-10}"
IMAGE_TAG="sofia-cloudi-bench:2.0.7"

echo "========================================================="
echo "  Building CloudI + SOFIA Same-BEAM Benchmark Image"
echo "========================================================="
docker build -t "$IMAGE_TAG" "$SCRIPT_DIR"

echo "Running CloudI and SOFIA on the exact same container/BEAM runtime..."
mkdir -p "$ROOT_DIR/benchmarks/results"
docker run --rm \
    -v "$ROOT_DIR:/workspace" \
    -w /workspace \
    "$IMAGE_TAG" \
    bash -lc "
        set -euo pipefail
        CLOUDI_PA=\$(ls -d /opt/cloudi/lib/*/ebin 2>/dev/null | tr '\n' ' ')
        erlc -pa \$CLOUDI_PA -o /tmp usecases/cloudi_benchmark/cloudi_bench_service.erl
        erl -noshell -pa /tmp \$CLOUDI_PA -eval \"cloudi_bench_service:run_bench(${PER_RUN}, ${K_RUNS}), init:stop().\"
        rebar3 compile
        erl -noshell -pa _build/default/lib/*/ebin -eval \"sofia_bench:run_same_beam_echo(${PER_RUN}, ${K_RUNS}), init:stop().\"
        python3 - <<'EOF'
import json, os, time
with open('benchmarks/results/cloudi_raw.json', 'r', encoding='utf-8') as f:
    cloudi_doc = json.load(f)
with open('benchmarks/results/sofia_same_beam_raw.json', 'r', encoding='utf-8') as f:
    sofia_doc = json.load(f)
merged = {
    'meta': {
        'otp_release': cloudi_doc['meta'].get('otp_release'),
        'per_run': cloudi_doc['meta'].get('per_run'),
        'k_runs': cloudi_doc['meta'].get('k_runs'),
        'timestamp_utc': int(time.time()),
        'environment': 'Same Ubuntu 24.04 / Erlang OTP container'
    },
    'cloudi': cloudi_doc['cloudi'],
    'sofia': sofia_doc['sofia']
}
out_path = 'benchmarks/results/cloudi_comparison.json'
with open(out_path, 'w', encoding='utf-8') as f:
    json.dump(merged, f, indent=2)
print(f'Wrote merged same-BEAM comparison to {out_path}')
EOF
    "
