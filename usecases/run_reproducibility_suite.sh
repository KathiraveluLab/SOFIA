#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
WITH_DOCKER=0
if [[ "${1:-}" == "--with-docker" ]]; then
    WITH_DOCKER=1
fi

echo "========================================================="
echo "  SOFIA Master Reproducibility & Parity Suite"
echo "========================================================="

# 1. Build and run EUnit unit and integration tests
echo "[1/5] Running EUnit test suite..."
cd "$ROOT_DIR"
rebar3 eunit

# 2. Run single-node micro-benchmarks, fault/resource, ablation, scalability matrix, and use cases
#    (each in a fresh BEAM VM so leftover Mnesia tables never pollute RAM measurements)
echo "[2/5] Running micro-benchmarks, fault/resource, ablation, scalability matrix, and use cases..."
PA_ARGS="-pa $ROOT_DIR/_build/default/lib/*/ebin -pa $ROOT_DIR/_build/test/lib/*/ebin"
rebar3 compile
erl -noshell $PA_ARGS -eval "sofia_bench:run_micro_ci(), init:stop()."
erl -noshell $PA_ARGS -eval "sofia_bench:run_fault_and_resource(), init:stop()."
erl -noshell $PA_ARGS -eval "sofia_bench:run_ablation(), init:stop()."
erl -noshell $PA_ARGS -eval "sofia_bench:run_scalability_matrix(full), init:stop()."
erl -noshell $PA_ARGS -eval "usecases_runner:run(), init:stop()."
erl -noshell $PA_ARGS -eval "benchmark_usecases:run(full), init:stop()."

# 3. Run multi-node distributed cluster scalability benchmark (M = 1..5)
echo "[3/5] Running multi-node cluster scalability benchmark (1..5 nodes)..."
bash "$SCRIPT_DIR/run_cluster_scalability.sh" 5

# 4. Optional Docker-based competing stack, SOFIA HTTP-ingress, and CloudI same-BEAM benchmarks
if [[ "$WITH_DOCKER" -eq 1 ]]; then
    echo "[4/5] Running wired Envoy+Consul+Redis stack, SOFIA HTTP-ingress, and CloudI benchmarks..."
    bash "$SCRIPT_DIR/competing_stack/run_competing_stack_bench.sh" 1000 10 8
    bash "$SCRIPT_DIR/competing_stack/run_sofia_http_bench.sh" 1000 10 8
    bash "$SCRIPT_DIR/cloudi_benchmark/run_cloudi_bench.sh" 5000 10
else
    echo "[4/5] Skipping Docker benchmarks (pass --with-docker to run Envoy+Consul+Redis, SOFIA HTTP-ingress, and CloudI)."
fi

# 5. Regenerate LaTeX manuscript tables directly from JSON results
echo "[5/5] Generating paper LaTeX tables from JSON logs..."
python3 "$ROOT_DIR/benchmarks/generate_paper_tables.py" --init-placeholders

echo "========================================================="
echo "  Reproducibility suite completed!"
echo "========================================================="
