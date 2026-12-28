#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
RESULTS_DIR="$ROOT_DIR/benchmarks/results"
mkdir -p "$RESULTS_DIR"

cd "$ROOT_DIR"
rebar3 compile

PA_ARGS="-pa $ROOT_DIR/_build/default/lib/*/ebin -pa $ROOT_DIR/_build/test/lib/*/ebin"
MAX_NODES="${1:-5}"

for M in $(seq 1 "$MAX_NODES"); do
    echo "========================================================="
    echo "  Launching SOFIA cluster with M=${M} node(s)"
    echo "========================================================="
    PIDS=()
    for I in $(seq 1 "$M"); do
        DB_DIR="$ROOT_DIR/_build/scale_node${I}_db"
        PORT=$((8080 + I))
        rm -rf "$DB_DIR"
        mkdir -p "$DB_DIR"
        erl -sname "sofia_node${I}" -setcookie sofia_secret \
            -mnesia dir "\"${DB_DIR}\"" -noshell $PA_ARGS \
            -eval "application:set_env(sofia, gateway_port, ${PORT}), application:ensure_all_started(sofia)." &
        PIDS+=($!)
    done

    sleep 3

    erl -sname sofia_scale_orch -setcookie sofia_secret -noshell $PA_ARGS \
        -eval "case cluster_scalability_test:run(${M}) of ok -> init:stop(0); _ -> init:stop(1) end."

    # Graceful shutdown of cluster nodes
    erl -sname sofia_scale_cleanup -setcookie sofia_secret -noshell \
        -eval "lists:foreach(fun(I) -> rpc:cast(list_to_atom(\"sofia_node\" ++ integer_to_list(I) ++ \"@\" ++ net_adm:localhost()), init, stop, []) end, lists:seq(1, ${M})), init:stop()."
    for PID in "${PIDS[@]}"; do
        wait "$PID" 2>/dev/null || true
    done
    for I in $(seq 1 "$M"); do
        rm -rf "$ROOT_DIR/_build/scale_node${I}_db"
    done
done

# Aggregate per-node JSON snippets into benchmarks/results/cluster_scalability.json
python3 - "$RESULTS_DIR" "$MAX_NODES" <<'EOF'
import json, os, sys
results_dir, max_nodes = sys.argv[1], int(sys.argv[2])
entries = []
for m in range(1, max_nodes + 1):
    p = os.path.join(results_dir, f"cluster_node_{m}.json")
    if os.path.exists(p):
        with open(p, "r", encoding="utf-8") as f:
            entries.append(json.load(f))
out = {"meta": {"max_nodes": max_nodes}, "cluster_scaling": entries}
out_path = os.path.join(results_dir, "cluster_scalability.json")
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(out, f, indent=2)
print(f"Wrote aggregated cluster scalability results to {out_path}")
EOF
